# REST requests and vendor-file downloads: the per-request policy (timeouts,
# retries, rate cap, connections), the retry schedule shared by every
# adapter, and the resumable Range downloader the vendor fetchers use.

# Concurrent Range requests per vendor file: a ceiling of courtesy to the
# vendors' hosts, well inside HTTP.jl's connection pool (16 per host).
const MAX_DOWNLOAD_CONNECTIONS = 8

"""
    RestPolicy(request_timeout_s, connect_timeout_s, max_retries;
               rng = Xoshiro(), max_download_rate = Inf, download_connections = 1)
    RestPolicy()                 # 30 s, 10 s, 5 retries, no download cap, one connection
    RestPolicy(cfg::Config)      # the `[rest]` table, jitter seeded from `[rng] seed`

How a provider's REST requests are bounded: the read timeout and the connection
timeout, both in whole seconds, and the number of retries on a transient
failure. Without a read timeout, a server that accepts the connection and then
goes silent blocks the request's task indefinitely, and a backfill with it.
`max_download_rate` caps the transfer rate of vendor files (Binance dumps, ITCH
and IEX day files) in bytes per second, so a multi-gigabyte download does not
take the whole of a shared link; `Inf` leaves it uncapped.
`download_connections` (1 to 8) is the number of Range requests a vendor file
is fetched on at once, for hosts whose path limits each TCP connection; the
cap applies to their sum.
`rng` draws the jitter of the retry backoff. Two policies are equal when their
bounds are; the generator is not compared.
"""
struct RestPolicy
    request_timeout_s::Int
    connect_timeout_s::Int
    max_retries::Int
    rng::Xoshiro
    max_download_rate::Float64
    download_connections::Int
    function RestPolicy(
        request_timeout_s::Integer,
        connect_timeout_s::Integer,
        max_retries::Integer;
        rng::Xoshiro = Xoshiro(),
        max_download_rate::Real = Inf,
        download_connections::Integer = 1,
    )
        request_timeout_s >= 1 ||
            throw(ArgumentError("request_timeout_s must be >= 1, got $request_timeout_s"))
        connect_timeout_s >= 1 ||
            throw(ArgumentError("connect_timeout_s must be >= 1, got $connect_timeout_s"))
        max_retries >= 0 ||
            throw(ArgumentError("max_retries must be >= 0, got $max_retries"))
        max_download_rate > 0 || throw(
            ArgumentError(
                "max_download_rate must be positive (Inf for no cap), got $max_download_rate",
            ),
        )
        1 <= download_connections <= MAX_DOWNLOAD_CONNECTIONS || throw(
            ArgumentError(
                "download_connections must be in 1:$MAX_DOWNLOAD_CONNECTIONS, got $download_connections",
            ),
        )
        return new(
            request_timeout_s,
            connect_timeout_s,
            max_retries,
            rng,
            max_download_rate,
            download_connections,
        )
    end
end

Base.:(==)(a::RestPolicy, b::RestPolicy) =
    a.request_timeout_s == b.request_timeout_s &&
    a.connect_timeout_s == b.connect_timeout_s &&
    a.max_retries == b.max_retries &&
    a.max_download_rate == b.max_download_rate &&
    a.download_connections == b.download_connections
Base.hash(p::RestPolicy, h::UInt) = hash(
    p.request_timeout_s,
    hash(
        p.connect_timeout_s,
        hash(p.max_retries, hash(p.max_download_rate, hash(p.download_connections, h))),
    ),
)

RestPolicy() = RestPolicy(30, 10, 5)
# The REST generator takes the master seed's neighbor, so REST retries and
# stream reconnects draw from independent streams of one recorded seed.
# `max_download_mb_s` is in 10⁶ bytes per second, 0 meaning no cap.
RestPolicy(cfg::Config) = RestPolicy(
    cfg.rest_request_timeout_s,
    cfg.rest_connect_timeout_s,
    cfg.rest_max_retries;
    rng = Xoshiro(UInt64(cfg.rng_seed) ⊻ 0x1),
    max_download_rate = cfg.rest_max_download_mb_s > 0 ?
                        1e6 * cfg.rest_max_download_mb_s : Inf,
    download_connections = cfg.rest_download_connections,
)

# Jittered exponential backoff: `base · 2^attempt`, capped at `cap`, scaled by
# a uniform factor in [0.5, 1.5) drawn from `rng`.
_backoff_delay(rng, base::Real, attempt::Integer, cap::Real) =
    min(base * 2.0^attempt, cap) * (0.5 + rand(rng))

# HTTP statuses retried with backoff: rate limiting (429) and transient
# server errors. Other client errors fail at once.
const RETRYABLE_STATUS = (429, 500, 502, 503, 504)

# Transport failures worth retrying: the connection could not be made, the
# server went silent past the read timeout, or the stream broke mid-response.
_transient(e) =
    e isa HTTP.ConnectError ||
    e isa HTTP.TimeoutError ||
    e isa HTTP.RequestError ||
    e isa Base.IOError ||
    e isa EOFError

# How often a retry's backoff looks at its `stopped` predicate, in seconds.
const STOP_POLL_S = 0.1

# Run `f` under the policy's retry schedule: a retryable HTTP status or a
# transport failure is retried with exponential backoff (or the server's
# Retry-After), anything else propagates at once. Under a `stopped` predicate
# no try begins once it is true: a failure that would have been retried throws
# `InterruptException` instead, unlogged, and so does a backoff under way, at
# its next look at the predicate. A failure that would not have been retried
# is thrown as raised, stopped or not. A `ResourceError` raised inside a
# request's handler is thrown as raised and never retried.
function _with_retry(f, policy::RestPolicy; stopped = nothing)
    for attempt in 0:policy.max_retries
        _is_stopped(stopped) && throw(InterruptException())
        try
            return f()
        catch e
            # An interrupt that arrives inside a request comes out wrapped by
            # HTTP.jl as a transport error, which would be retried.
            has_wrapped_exception(e, InterruptException) && throw(InterruptException())
            # So does a failure of the package's own raised in a handler, a
            # write the disk cannot take: it is thrown as raised, not retried.
            has_wrapped_exception(e, ResourceError) &&
                throw(unwrap_exception_until(e, ResourceError))
            status = e isa HTTP.StatusError && e.status in RETRYABLE_STATUS
            ((status || _transient(e)) && attempt < policy.max_retries) || rethrow()
            ra =
                status ? tryparse(Float64, HTTP.header(e.response, "Retry-After", "")) :
                nothing
            # A Retry-After that is not a non-negative number of seconds (an HTTP
            # date, a negative value) falls back to the backoff schedule, which
            # is capped at a minute. A server's own Retry-After is honored up
            # to ten minutes: retrying earlier is what a venue answers with a
            # ban (Binance: 418). A longer one fails the request.
            delay = if ra !== nothing && isfinite(ra) && ra >= 0
                ra > 600 && rethrow()
                ra
            else
                min(_backoff_delay(policy.rng, 1.0, attempt, Inf), 60.0)
            end
            # Stopped, the failure is not retried and no retry is announced.
            _is_stopped(stopped) && throw(InterruptException())
            if status
                @warn "REST status $(e.status); retrying" attempt delay =
                    round(delay; digits = 1)
            else
                @warn "REST transport failure; retrying" attempt delay =
                    round(delay; digits = 1) exception = e
            end
            _backoff(delay, stopped)
        end
    end
end

_is_stopped(::Nothing) = false
_is_stopped(stopped) = stopped()::Bool

# The pause before a retry. Under a `stopped` predicate it ends once the
# predicate is true. Without one the caller sleeps in pieces (`_sleep_often`).
_backoff(delay::Real, ::Nothing) = _sleep_often(delay)
_backoff(delay::Real, stopped) = (timedwait(stopped, delay; pollint = STOP_POLL_S); nothing)

# What a call without an interactive thread says at its start. Julia throws an
# interrupt in the task its first thread is running or, while that thread is
# idle, in the task that last waited on it. With an interactive thread that is
# the caller alone. Without one the call's tasks share the thread with it and
# the interrupt can land in any of them: `risk` says what that costs. It is
# `nothing` for a vendor download, whose transfer ends with the interrupt
# whichever of its own tasks takes it. The refresh timer of a session's lock
# is not one of them: through 2.4.4 it took an interrupt that arrived after
# the lock's first refresh, a minute into the session, while every task of the
# transfer waited, as on a host gone silent, and the call went on. The caller
# now waits anew every few milliseconds (`_wait_often`), which leaves the
# timer that long after each refresh. With a second thread in the pool the
# interrupt can also end the process, with a fatal error raised in a task that
# is finishing, where nothing catches it (JuliaLang/julia#56462).
function _warn_shared_thread(
    risk::Union{Nothing,AbstractString};
    interactive::Integer = Threads.nthreads(:interactive),
    default::Integer = Threads.nthreads(:default),
)
    interactive == 0 || return nothing
    if risk === nothing
        default > 1 || return nothing
        what = "with more than one thread an interrupt can end the Julia process"
    elseif default > 1
        what = "$risk, and with more than one thread it can end the Julia process"
    else
        what = String(risk)
    end
    # The layout can come from the option or from JULIA_NUM_THREADS: the advice
    # names what to ask for.
    @warn "no interactive thread: $what; start Julia with an interactive thread " *
          "(--threads=auto or --threads=N,1)"
    return nothing
end

# The longest pause between two looks of a caller that waits for a task it
# started, in seconds, as asked of `sleep`, whose timer adds a millisecond.
const CALLER_POLL_S = 0.01

# The pause before the next look of a caller that has waited `waited_ns`: a
# twentieth of that time, from a millisecond up to `CALLER_POLL_S`.
_look_pause(waited_ns::Integer) = clamp(waited_ns / 2.0e10, 0.001, CALLER_POLL_S)

# Wait for `task` to end, waiting anew at least every `CALLER_POLL_S`; nothing is
# thrown for a task that failed. Julia throws an interrupt in the task that last
# waited on its first thread. A caller that waited there once, for a request of
# seconds or a chunk of minutes, is that task only until another one waits
# there, and without an interactive thread others do: the refresh timer of a
# session's lock, from its first refresh on, took the interrupt whenever the
# request's own tasks were waiting on a silent host, and the call went on. A
# caller that waits anew every few milliseconds is the last to have waited but
# for that long after another task did. The pause between two looks follows
# the time waited so far (`_look_pause`), so that a task's end is seen within
# about a twentieth of its duration: a fixed pause of 10 ms cost each chunk of
# a transfer 5.5 ms on average, which doubled the time of one from a host on
# the same machine.
function _wait_often(task::Task)
    began = time_ns()
    while !istaskdone(task)
        sleep(_look_pause(time_ns() - began))
    end
    return nothing
end

# A pause of `delay` seconds in the caller's own task, slept in pieces of at
# most `STOP_POLL_S`: the caller waits anew with each piece, as in
# `_wait_often`. The time is taken from the monotonic clock, as `sleep` takes
# it: a step of the system's clock neither cuts short a pause that a server
# asked for nor stretches one. A delay that is negative or not finite is
# refused, as `sleep` refuses it; a finite one too long for a timer, which
# `sleep` refuses as well, is slept piece by piece.
function _sleep_often(delay::Real)
    delay >= 0 && isfinite(delay) || throw(ArgumentError("cannot sleep for $delay seconds"))
    began = time_ns()
    while true
        left = delay - (time_ns() - began) / 1.0e9
        left > 0 || return nothing
        sleep(min(left, STOP_POLL_S))
    end
end

# `f()` in a task of the default pool, its value returned and its failure thrown
# as raised. HTTP.jl runs a request in tasks of the pool of the task that sends
# it; from the main task they would wait on the first thread, where Julia throws
# an interrupt in the task that last waited there, the one reading the response.
# Taken there while the body arrives, the interrupt does not reach the caller:
# the caller gets the read timeout instead, which is retried, and the interrupt
# is lost. Here, with an interactive thread, only the caller waits on that
# thread; without one it waits anew every few milliseconds (`_wait_often`), so
# that it is the task that last waited there. An interrupt in its wait is thrown
# at once, and the request ends on its own, within its timeouts.
function _in_default_pool(f)
    task = Threads.@spawn f()
    _wait_often(task)
    istaskfailed(task) && throw(task.exception)
    return fetch(task)
end

# A GET on the policy's retry schedule, sent from a task of the default pool.
_get_with_retry(url, headers; query = nothing, policy::RestPolicy = RestPolicy()) =
    _with_retry(policy) do
        _in_default_pool() do
            HTTP.get(
                url,
                headers;
                query,
                retry = false,
                readtimeout = policy.request_timeout_s,
                connect_timeout = policy.connect_timeout_s,
            )
        end::HTTP.Response
    end

# One request for a caller that reads the status itself, 404 included: a
# retryable status is retried on the policy's schedule and thrown when it
# persists, any other response is returned as it came. The request is sent from
# a task of the default pool (`_in_default_pool`).
function _request_with_retry(
    method::AbstractString,
    url::AbstractString,
    policy::RestPolicy;
    query = nothing,
)
    kw = (;
        retry = false,
        status_exception = false,
        readtimeout = policy.request_timeout_s,
        connect_timeout = policy.connect_timeout_s,
    )
    return _with_retry(policy) do
        r = _in_default_pool() do
            query === nothing ? HTTP.request(method, url; kw...) :
            HTTP.request(method, url; query, kw...)
        end::HTTP.Response
        r.status in RETRYABLE_STATUS &&
            throw(HTTP.StatusError(r.status, method, String(url), r))
        r
    end::HTTP.Response
end

# `policy` with a generator of its own, seeded from `policy`'s: a task that
# sends requests while others do draws its backoff jitter from it, a `Xoshiro`
# not being safe to share between threads.
_own_rng(policy::RestPolicy) = RestPolicy(
    policy.request_timeout_s,
    policy.connect_timeout_s,
    policy.max_retries;
    rng = Xoshiro(rand(policy.rng, UInt64)),
    max_download_rate = policy.max_download_rate,
    download_connections = policy.download_connections,
)

# The pause between two tries for a lock that `_lock_through_interrupts` awaits,
# in seconds.
const LOCK_POLL_S = 0.001

# `f()` under `l`, taken whatever interrupts arrive while it is awaited: the
# last of them is thrown once `f()` has run and `l` is released, otherwise
# `f()`'s value is returned. The few statements a stop or the end of a transfer
# must complete would otherwise be skipped by a second Ctrl-C. The lock is
# tried and not awaited: taking it, `f()` and its release run inside one
# `disable_sigint`, where Julia holds an interrupt signal back until the region
# ends, so that none parts the taking of the lock from the record of it or cuts
# `f()` short. The deferral belongs to the thread, not to the task: `f` must
# not block. An `InterruptException` that `f()` throws itself is thrown on.
# When `f()` fails otherwise, an interrupt taken while `l` was awaited, or a
# signal held back while `f()` ran, is thrown in place of that failure. Julia's
# forced interrupt, which several signals in quick succession bring about
# while the first is still undelivered, is not held back.
function _lock_through_interrupts(f, l)
    interrupt = nothing
    done = Ref(false)                   # `f()` has run and `l` is released
    value = Ref{Any}(nothing)
    while !done[]
        try
            disable_sigint() do
                trylock(l) || return nothing
                try
                    value[] = f()
                finally
                    unlock(l)
                    done[] = true
                end
                return nothing
            end
            done[] || sleep(LOCK_POLL_S)
        catch e
            # A failure of `f()` does not displace an interrupt taken before it.
            e isa InterruptException ||
                (done[] && interrupt !== nothing ? throw(interrupt) : rethrow())
            interrupt = e
        end
    end
    interrupt === nothing || throw(interrupt)
    return value[]
end

# The pause between two looks at the state of a parallel transfer by a task
# that waits for it to change, in seconds.
const HANDOVER_POLL_S = 0.01

# `f()` under `l`, taken through interrupts, again every `HANDOVER_POLL_S`
# until it returns something other than `nothing`, which is returned: the wait
# of a task for a change of what `l` protects. `l` is held for the look alone
# and never across the pause, so that an interrupt in the wait leaves it
# free. A failure of `f`, or an interrupt, is thrown as
# `_lock_through_interrupts` throws it.
function _poll_under(f, l)
    while true
        value = _lock_through_interrupts(f, l)
        value === nothing || return value
        sleep(HANDOVER_POLL_S)
    end
end

# The file writes of a download attempt that its caller can stop: once
# `stopped` is set, under `lock`, the attempt opens and writes nothing more.
# A guard made by `_child` is stopped with its parent as well: each try of an
# attempt writes under one, stopped when the try ends, so that a request left
# running after its try timed out writes nothing once the next try has begun.
# A child shares its parent's lock by default, which lets a stop of the parent
# wait for a write of the child (the tries of `_download_resumable`). With
# `own_lock = true` it is stopped with its parent through the flag alone and
# has a lock of its own, for the tries of `_fetch_range`, whose parent's lock
# nobody awaits and whose `_stop!` would otherwise wait behind the writes of
# the other connections.
struct _WriteGuard
    stopped::Threads.Atomic{Bool}
    lock::ReentrantLock
    parent::Union{Nothing,_WriteGuard}
end
_WriteGuard() = _WriteGuard(Threads.Atomic{Bool}(false), ReentrantLock(), nothing)
_child(g::_WriteGuard; own_lock::Bool = false) =
    _WriteGuard(Threads.Atomic{Bool}(false), own_lock ? ReentrantLock() : g.lock, g)

_stopped(g::_WriteGuard) = g.stopped[] || (g.parent !== nothing && _stopped(g.parent))
# The flag is set before the lock is awaited, and the wait holds through
# interrupts, the last of which is thrown once the lock has been taken: a stop
# returns or throws only after a write in progress has ended.
function _stop!(g::_WriteGuard)
    g.stopped[] = true
    _lock_through_interrupts(() -> nothing, g.lock)
    return nothing
end

# `f()` under `guard`'s lock, unless the guard has been stopped: then an
# `InterruptException` is thrown in the handler of the request writing under
# it, which closes its stream before passing the failure on
# (`_closing_on_failure`). Without a guard, `f()`. The lock is taken through
# interrupts (`_lock_through_interrupts`): an interrupt signal that reached
# the writing task as it released a lock taken with `@lock` would leave the
# lock held, and a stop would await it without end. `f` therefore must not
# switch tasks; an open, a write and its flush do not.
_guarded(f, ::Nothing) = f()
function _guarded(f, guard::_WriteGuard)
    return _lock_through_interrupts(guard.lock) do
        _stopped(guard) && throw(InterruptException())
        f()
    end
end

# `f(io)` on `path` opened in `mode` under `guard`, the file closed afterwards.
# A close that reports a full disk throws `ResourceError`, as the open and a
# write do: a network filesystem may report one only there. It does so also
# when `f` has failed, since a failure of the transport would be retried onto
# bytes the close has just reported as not stored. Any other failure of the
# close after a failure of `f` is dropped, an interrupt excepted, and the
# failure of `f` passed on. `opener` is passed on to `_open_checked`.
function _open_guarded(f, path::AbstractString, mode::AbstractString, guard, opener = open)
    io = _guarded(() -> _open_checked(path, mode, opener), guard)
    value = try
        f(io)
    catch
        try
            _close_checked(io, path)
        catch e
            (e isa InterruptException || e isa ResourceError) && rethrow()
        end
        rethrow()
    end
    _close_checked(io, path)
    return value
end

# The stream of a response whose body will not be read, closed, so that HTTP.jl
# does not read what remains of it. Whatever closing a broken stream throws is
# dropped, an interrupt excepted: the response is judged by its head either
# way.
function _close_unread(http)
    try
        close(http)
    catch e
        e isa InterruptException && rethrow()
    end
    return nothing
end

# `f()` as the handler of a streamed request on `http`. When `f` fails, the
# stream is closed before the failure is passed on: HTTP.jl would first read
# what remains of the response, outside `_paced_copy!` and so outside the rate
# cap, on a connection it then closes anyway.
function _closing_on_failure(f, http)
    try
        return f()
    catch
        # The failure passed on is `f`'s, whatever closing a broken stream meets,
        # an interrupt excepted.
        _close_unread(http)
        rethrow()
    end
end

# `f()` in a task of the default pool, awaited; its failure is thrown as
# raised. Whatever ends the wait otherwise, an interrupt in the caller or a
# failure of the attempt, the attempt's writes stop, after one in progress,
# before anything is thrown; an interrupt is thrown then, and the attempt's
# request ends on its own. The attempt is started inside the handler that
# stops it: an interrupt between its start and the wait stops it as well. The
# caller waits anew every few milliseconds (`_wait_often`).
function _await_attempt(f, guard::_WriteGuard)
    attempt = try
        task = Threads.@spawn f()
        _wait_often(task)
        task
    catch
        _stop!(guard)
        rethrow()
    end
    if istaskfailed(attempt)
        _stop!(guard)
        throw(attempt.exception)
    end
    return nothing
end

# Fetch `url` into `path` in bounded Range requests of `chunk_bytes`, resuming
# a `<path>.partial` left by an earlier attempt. HTTP.jl's read timeout bounds
# a whole request, so one request per chunk keeps a transfer of hours inside
# the policy's timeouts, and a dropped connection costs one chunk, retried on
# the policy's schedule. A server that ignores the range (200) streams the
# whole body in one request; a 404 on a file of which this call has received
# nothing returns `found = false` with nothing written, and a `<path>.partial`
# of an earlier call is left in place; a 404 after a 200 or 206 of the same
# call throws `VendorError` and keeps the partial file; 416 past the end means
# the partial file is already complete. A write the disk cannot take throws
# `ResourceError`. The body is read at no more than the policy's
# `max_download_rate`. With `download_connections > 1`, once a 206 has named
# the total length the rest is fetched on that many connections
# (`_download_parallel!`). Progress is logged every `progress_s` seconds.
# Returns `(; found, headers)`, the headers of the last 200 or 206 response
# (empty when there was none), for the caller's integrity check.
# Each request runs in a task of the default pool, and HTTP.jl's tasks for it
# with it: on the caller's thread, the first thread for a script, an interrupt
# landed in one of them and was lost, or held until the chunk had arrived. An
# interrupt in the caller's wait is thrown once a write in progress has ended;
# it, a failure of the attempt and the end of each try stop the writes to
# `<path>.partial` of the requests they leave running, and such a request
# closes its stream at its next block.
function _download_resumable(
    url::AbstractString,
    path::AbstractString,
    policy::RestPolicy;
    chunk_bytes::Integer = 8 << 20,
    progress_s::Real = 300,
)
    chunk_bytes >= 1 || throw(ArgumentError("chunk_bytes must be >= 1, got $chunk_bytes"))
    tmp = path * ".partial"
    found = true
    resp_headers = Pair{String,String}[]
    total = Int64(-1)                   # from Content-Range, once a 206 names it
    served = false                      # a 200 or 206 has answered in this call
    mark = Ref((time(), isfile(tmp) ? filesize(tmp) : Int64(0)))
    progress(bytes) = _log_progress!(mark, path, bytes, total, progress_s)
    while true
        before = isfile(tmp) ? filesize(tmp) : Int64(0)
        total >= 0 && before >= total && break
        if total >= 0 && policy.download_connections > 1 && total - before > chunk_bytes
            _download_parallel!(
                url,
                tmp,
                before,
                total,
                policy,
                Int64(chunk_bytes);
                progress,
            )
            # Every chunk was appended whole, or the transfer has thrown: a
            # file that did not grow would be asked for again without end.
            filesize(tmp) > before || throw(
                VendorError(String(url), "no progress downloading $url at byte $before"),
            )
            continue
        end
        done = false
        guard = _WriteGuard()
        apolicy = _own_rng(policy)        # drawn here, before the attempt runs
        # The offset is read inside the retry: a request that failed mid-body
        # has already appended what it received, and the next attempt must
        # continue from there, not from where the failed one started. A
        # stopped attempt begins no further try (`_with_retry`).
        _await_attempt(guard) do
            _with_retry(apolicy; stopped = () -> _stopped(guard)) do
                have = isfile(tmp) ? filesize(tmp) : Int64(0)
                # Each try judges its own response and keeps the verdict to
                # itself until it ends: what an earlier one concluded before its
                # connection failed does not carry over, and a request left
                # running after its try timed out records nothing.
                try_found = true
                try_done = false
                try_total = nothing         # the total length a 206 named
                try_headers = nothing
                bad_start = nothing         # where a 206 started, when not at `have`
                bad_status = 0
                bad_message = Ref{Any}(nothing)
                # This try writes under a guard of its own, stopped when the try
                # ends: a request left running after it timed out writes nothing
                # once the next try has begun.
                tguard = _child(guard)
                try
                    HTTP.open(
                        "GET",
                        url,
                        ["Range" => "bytes=$(have)-$(have + chunk_bytes - 1)"];
                        retry = false,
                        status_exception = false,
                        readtimeout = _chunk_timeout(policy, chunk_bytes),
                        connect_timeout = policy.connect_timeout_s,
                    ) do http
                        _closing_on_failure(http) do
                            HTTP.startread(http)
                            st = http.message.status
                            # Only a response that carries the file describes it (a 416 on
                            # a complete partial carries no checksum header).
                            st in (200, 206) && (
                                try_headers = [
                                    String(k) => String(v) for
                                    (k, v) in http.message.headers
                                ]
                            )
                            if st == 404
                                try_found = false
                                try_done = true
                            elseif st == 206
                                range = HTTP.header(http.message, "Content-Range", "")
                                start = _content_range_start(range)
                                if start != have
                                    bad_start = start           # raised outside the handler: not a transport error
                                    # Closed unread, as in `_fetch_range`.
                                    _close_unread(http)
                                else
                                    try_total = _content_range_total(range)
                                    _open_guarded(tmp, "a", tguard) do f
                                        _paced_copy!(
                                            f,
                                            http,
                                            policy.max_download_rate;
                                            guard = tguard,
                                        )
                                    end
                                end
                            elseif st == 200                 # the range was ignored: the whole body
                                _open_guarded(tmp, "w", tguard) do f
                                    _paced_copy!(
                                        f,
                                        http,
                                        policy.max_download_rate;
                                        guard = tguard,
                                    )
                                end
                                try_done = true
                            elseif st == 416                 # nothing past `have`: complete
                                try_done = true
                            else
                                bad_status = st             # raised outside the handler, see below
                                bad_message[] = http.message
                            end
                        end
                    end
                finally
                    _stop!(tguard)
                    # What the response's head said of the file stands, whatever
                    # became of its body.
                    try_headers === nothing || (resp_headers = try_headers; served = true)
                    try_total === nothing || (total = try_total)
                end
                # Raised here and not inside the handler: an exception thrown there
                # arrives wrapped as a transport failure and would be retried on
                # every status, where `_with_retry` retries only RETRYABLE_STATUS.
                bad_status != 0 &&
                    throw(HTTP.StatusError(bad_status, "GET", String(url), bad_message[]))
                bad_start === nothing || throw(
                    VendorError(
                        String(url),
                        "$url answered the range from byte $bad_start, not the requested $have: " *
                        "refusing to splice",
                    ),
                )
                # A 404 for a file this call has received part of: the host
                # fails to deliver it. The partial file stays for a later call.
                !try_found &&
                    served &&
                    throw(
                        VendorError(
                            String(url),
                            "$url answered 404 in the middle of a transfer; " *
                            "the partial file is kept",
                        ),
                    )
                # The request has returned: its verdict stands.
                found = try_found
                done = try_done
                return nothing
            end
        end
        done && break
        filesize(tmp) > before ||
            throw(VendorError(String(url), "no progress downloading $url at byte $before"))
        progress(filesize(tmp))
    end
    # Reported absent. A `<path>.partial` of an earlier call stays: where the host
    # serves the file again, a later call resumes from it.
    found || return (; found = false, headers = resp_headers)
    mv(tmp, path; force = true)
    return (; found = true, headers = resp_headers)
end

# Bytes `have:total-1` of `url` appended to `tmp` on `download_connections`
# connections. Each connection claims the next chunk, fetches it into memory
# (`_fetch_range`) and hands it over; chunks are appended strictly in order, so
# `tmp` remains a prefix of the remote file and an interrupted transfer
# resumes as a sequential one would, losing at most the chunks in memory. No
# connection runs more than `2n` chunks ahead of the file, which bounds the
# memory held at about `3n` chunks. The rate cap is shared
# out evenly. The first failure (after the policy's retries) ends the
# transfer and is rethrown; a request in flight closes its stream at its next
# block, and no connection begins another try. A chunk the disk cannot take
# ends the transfer with a `ResourceError`, the file still a prefix of the
# remote one.
# `progress` is called with the length of `tmp` after each append.
#
# What the tasks share is read and changed under one lock, taken through
# interrupts (`_lock_through_interrupts`) and held for a few statements. A
# task that waits, the caller for the next chunk or a connection for the file
# to catch up, looks again every `HANDOVER_POLL_S` and holds no lock
# meanwhile (`_poll_under`). An interrupt taken by any of them, in a wait or
# in the instant a lock is released, thus leaves the lock free for the
# others: under a condition and `@lock` it could stay held, with the other
# tasks waiting behind it.
#
# The connections run in the default pool. Julia throws an interrupt in the
# task that last waited on its first thread, and connections there, with the
# HTTP.jl tasks each of them makes, would take a Ctrl-C meant for a caller on
# that thread: it was lost, or held until the chunk in flight had arrived.
# Here only the caller waits on it, and an interrupt as the connections start or
# while the transfer records its end still ends every connection.
# Each connection draws its backoff jitter from a generator of its own.
function _download_parallel!(
    url::AbstractString,
    tmp::AbstractString,
    have::Int64,
    total::Int64,
    policy::RestPolicy,
    chunk_bytes::Int64;
    progress = _ -> nothing,
)
    n = policy.download_connections
    rate = policy.max_download_rate / n
    starts = have:chunk_bytes:(total-1)
    window = 2n
    # The shared state below is read and changed only under `state`.
    state = ReentrantLock()
    fetched = Dict{Int,Vector{UInt8}}()
    next = Ref(1)                       # the next chunk to claim
    written = Ref(0)                    # chunks appended to `tmp`
    failure = Ref{Any}(nothing)         # the first error, rethrown below
    # Flagged with `failure`: connections stop retrying, and what a request in
    # flight still receives is refused. The flag is set and the guard's lock
    # not awaited: a connection writes to memory that the transfer drops.
    guard = _WriteGuard()
    # The end of the transfer, recorded with its first failure.
    function fail!(e)
        _lock_through_interrupts(state) do
            guard.stopped[] = true
            failure[] === nothing && (failure[] = e)
            return nothing
        end
        return nothing
    end
    function connection(cpolicy::RestPolicy)
        try
            while true
                k = _lock_through_interrupts(state) do
                    (failure[] === nothing && next[] <= length(starts)) || return 0
                    next[] += 1
                    return next[] - 1
                end::Int
                k == 0 && break
                # The chunk is claimed; its request waits until the file is
                # within `window` chunks of it, or the transfer has failed.
                proceed = _poll_under(state) do
                    failure[] === nothing || return false
                    return k - written[] > window ? nothing : true
                end::Bool
                proceed || break
                a = starts[k]
                chunk = _fetch_range(
                    url,
                    a,
                    min(a + chunk_bytes, total) - 1,
                    cpolicy,
                    rate;
                    guard,
                )
                _lock_through_interrupts(() -> (fetched[k] = chunk; nothing), state)
            end
        catch e
            fail!(e)
        end
        return nothing
    end
    try
        for _ in 1:min(n, length(starts))
            cpolicy = _own_rng(policy)        # drawn here, before any connection runs
            Threads.@spawn connection(cpolicy)
        end
        for k in eachindex(starts)
            chunk = _poll_under(state) do
                haskey(fetched, k) && return pop!(fetched, k)
                failure[] === nothing || throw(failure[])
                return nothing
            end::Vector{UInt8}
            _open_guarded(f -> _write_through(f, chunk), tmp, "a", nothing)
            _lock_through_interrupts(() -> (written[] = k; nothing), state)
            progress(starts[k] + length(chunk))
        end
    catch e
        fail!(e)
        rethrow()
    end
    return nothing
end

# Bytes `a:b` of `url` at no more than `rate` bytes per second, in one Range
# request retried on the policy's schedule from the last byte received. Only a
# 206 that starts where asked is accepted; the stream of a 200, or of a 206
# from another offset, is closed unread before the response is refused. Under
# a stopped `guard` it begins no further try, and a request in flight is
# refused its next block. Each try writes to the chunk's buffer under a guard
# of its own, with a lock of its own, stopped when the try ends, as in
# `_download_resumable`: a request left running after its try timed out adds
# nothing once the next try has read where to resume.
function _fetch_range(
    url::AbstractString,
    a::Int64,
    b::Int64,
    policy::RestPolicy,
    rate::Float64;
    guard::_WriteGuard = _WriteGuard(),
)
    len = b - a + 1
    buf = IOBuffer(; sizehint = len)
    while position(buf) < len
        got = position(buf)
        _with_retry(policy; stopped = () -> _stopped(guard)) do
            from = a + position(buf)
            # An attempt that failed after its last byte left nothing to ask for.
            from > b && return nothing
            resp = HTTP.Response(0)
            start = Int64(-1)
            tguard = _child(guard; own_lock = true)
            try
                HTTP.open(
                    "GET",
                    url,
                    ["Range" => "bytes=$(from)-$(b)"];
                    retry = false,
                    status_exception = false,
                    readtimeout = _chunk_timeout(policy, b - from + 1; rate),
                    connect_timeout = policy.connect_timeout_s,
                ) do http
                    _closing_on_failure(http) do
                        HTTP.startread(http)
                        resp = http.message
                        # A body refused below is closed unread: left unread,
                        # HTTP.jl would read it, which may be the whole file, to
                        # its end or to the read timeout, outside the rate cap.
                        if resp.status == 206
                            start =
                                _content_range_start(HTTP.header(resp, "Content-Range", ""))
                            if start == from
                                _paced_copy!(buf, http, rate; guard = tguard)
                            else
                                _close_unread(http)
                            end
                        elseif resp.status == 200
                            _close_unread(http)
                        end
                    end
                end
            finally
                _stop!(tguard)
            end
            # judged outside the handler, where an error is not a transport failure
            resp.status in RETRYABLE_STATUS &&
                throw(HTTP.StatusError(resp.status, "GET", String(url), resp))
            resp.status == 206 || throw(
                VendorError(
                    String(url),
                    "$url answered bytes $from-$b with status $(resp.status), not 206",
                ),
            )
            start == from || throw(
                VendorError(
                    String(url),
                    "$url answered the range from byte $start, not the requested $from: " *
                    "refusing to splice",
                ),
            )
        end
        position(buf) > got || throw(
            VendorError(String(url), "no progress downloading $url at byte $(a + got)"),
        )
    end
    position(buf) == len ||
        throw(VendorError(String(url), "$url sent more than bytes $a-$b"))
    return take!(buf)
end

# Log a transfer's progress once `every` seconds have passed since the last
# report, whose time and byte count `mark` holds.
function _log_progress!(mark, path, bytes::Integer, total::Integer, every::Real)
    t0, b0 = mark[]
    t = time()
    t - t0 >= every || return nothing
    received_gb = round(bytes / 1e9; digits = 2)
    total_gb = total < 0 ? missing : round(total / 1e9; digits = 2)
    mb_s = round((bytes - b0) / max(t - t0, 1e-3) / 1e6; digits = 2)
    @info "downloading" file = basename(path) received_gb total_gb mb_s
    mark[] = (t, bytes)
    return nothing
end

# The request timeout of one chunk: the policy's timeout for connecting and
# the first byte, plus the time the chunk takes at 50 kB/s, the slowest host
# worth waiting for, or at the download cap (`rate`, the policy's by default)
# when that is lower still, with a quarter of it again as margin. A paced
# transfer takes the second term exactly, so without the first and the margin
# it would time out on any delay before the body.
_chunk_timeout(
    policy::RestPolicy,
    chunk_bytes::Integer;
    rate::Float64 = policy.max_download_rate,
) = policy.request_timeout_s + ceil(Int, 1.25 * chunk_bytes / min(50_000.0, rate))

# The pause that keeps a transfer on the schedule of its rate cap. Under a
# `guard` it ends once the guard is stopped, with the `InterruptException` a
# refused write throws: a stopped request closes its stream within about
# `STOP_POLL_S`, not after a pause that a block of megabytes makes long.
_pause(delay::Real, ::Nothing) = sleep(delay)
function _pause(delay::Real, guard::_WriteGuard)
    until = time() + delay
    while true
        _stopped(guard) && throw(InterruptException())
        left = until - time()
        left > 0 || return nothing
        sleep(min(left, STOP_POLL_S))
    end
end

# Copy a response body to `io` at no more than `rate` bytes per second,
# measured from the start of the request: whenever the bytes received run
# ahead of that schedule the reader sleeps, and TCP flow control holds the
# sender back; under a `guard` the pause ends when the guard is stopped.
# Pacing per request means a stall or a retry backoff earns no burst
# afterwards. Under a `guard`, each write reaches `io` under its lock, and
# none is made once the guard is stopped.
function _paced_copy!(
    io::IO,
    http,
    rate::Float64;
    guard::Union{Nothing,_WriteGuard} = nothing,
)
    t0 = time()
    n = 0
    while !eof(http)
        data = readavailable(http)
        n +=
            guard === nothing ? write(io, data) :
            _guarded(() -> _write_through(io, data), guard)::Int
        if isfinite(rate)
            ahead = n / rate - (time() - t0)
            ahead > 0 && _pause(ahead, guard)
        end
    end
    return n
end

# The first byte and the total length named by a `Content-Range: bytes
# a-b/total` header, or -1 for either when the header does not say. A 206
# without the header thus starts at -1, which matches no request.
function _content_range_start(value::AbstractString)
    m = match(r"bytes\s+(\d+)-\d+/", value)
    return m === nothing ? Int64(-1) : parse(Int64, m[1])
end
function _content_range_total(value::AbstractString)
    m = match(r"bytes\s+\d+-\d+/(\d+)", value)
    return m === nothing ? Int64(-1) : parse(Int64, m[1])
end

# SHA-256 of a file in lowercase hex: what a venue's checksum file states and
# what an import's sidecar records.
_sha256_hex(path::AbstractString) = bytes2hex(open(sha256, path))
