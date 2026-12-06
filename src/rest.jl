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
# is thrown as raised, stopped or not.
function _with_retry(f, policy::RestPolicy; stopped = nothing)
    for attempt in 0:policy.max_retries
        _is_stopped(stopped) && throw(InterruptException())
        try
            return f()
        catch e
            # An interrupt that arrives inside a request comes out wrapped by
            # HTTP.jl as a transport error, which would be retried.
            has_wrapped_exception(e, InterruptException) && throw(InterruptException())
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
# predicate is true.
_backoff(delay::Real, ::Nothing) = sleep(delay)
_backoff(delay::Real, stopped) = (timedwait(stopped, delay; pollint = STOP_POLL_S); nothing)

# `f()` in a task of the default pool, its value returned and its failure thrown
# as raised. HTTP.jl runs a request in tasks of the pool of the task that sends
# it; from the main task they would wait on the first thread, where Julia throws
# an interrupt in the task that last waited there, the one reading the response.
# Taken there while the body arrives, the interrupt does not reach the caller:
# the caller gets the read timeout instead, which is retried, and the interrupt
# is lost. Here only the caller waits on that thread; an interrupt in its wait
# is thrown at once, and the request ends on its own, within its timeouts.
function _in_default_pool(f)
    task = Threads.@spawn f()
    try
        wait(task)
    catch e
        e isa TaskFailedException && e.task === task && throw(task.exception)
        rethrow()
    end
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

# The file writes of a download attempt that its caller can stop: once
# `stopped` is set, under `lock`, the attempt opens and writes nothing more.
# A guard made by `_child` shares its parent's lock and is stopped with it as
# well: each try of an attempt writes under one, stopped when the try ends, so
# that a request left running after its try timed out writes nothing once the
# next try has begun.
struct _WriteGuard
    stopped::Threads.Atomic{Bool}
    lock::ReentrantLock
    parent::Union{Nothing,_WriteGuard}
end
_WriteGuard() = _WriteGuard(Threads.Atomic{Bool}(false), ReentrantLock(), nothing)
_child(g::_WriteGuard) = _WriteGuard(Threads.Atomic{Bool}(false), g.lock, g)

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
# (`_closing_on_failure`). Without a guard, `f()`.
_guarded(f, ::Nothing) = f()
function _guarded(f, guard::_WriteGuard)
    @lock guard.lock begin
        _stopped(guard) && throw(InterruptException())
        f()
    end
end

# `write` then `flush`: the bytes reach the file before the guard's lock is
# released. An `IOStream` holds up to 32 KiB of small writes back, and its close
# would write them after a stop.
function _write_through(io::IO, data)
    n = write(io, data)
    flush(io)
    return n
end

# `f(io)` on `path` opened in `mode` under `guard`, the file closed afterwards.
function _open_guarded(f, path::AbstractString, mode::AbstractString, guard)
    io = _guarded(() -> open(path, mode), guard)
    try
        return f(io)
    finally
        close(io)
    end
end

# `f()` as the handler of a streamed request on `http`. When `f` fails, the
# stream is closed before the failure is passed on: HTTP.jl would first read
# what remains of the response, outside `_paced_copy!` and so outside the rate
# cap, on a connection it then closes anyway.
function _closing_on_failure(f, http)
    try
        return f()
    catch
        try
            close(http)
        catch e
            # The failure passed on is `f`'s, whatever closing a broken stream
            # meets, an interrupt excepted.
            e isa InterruptException && rethrow()
        end
        rethrow()
    end
end

# `f()` in a task of the default pool, awaited; its failure is thrown as
# raised. Whatever ends the wait otherwise, an interrupt in the caller or a
# failure of the attempt, the attempt's writes stop, after one in progress,
# before anything is thrown; an interrupt is thrown then, and the attempt's
# request ends on its own. The attempt is started inside the handler that
# stops it: an interrupt between its start and the wait stops it as well.
function _await_attempt(f, guard::_WriteGuard)
    attempt = nothing
    try
        attempt = Threads.@spawn f()
        wait(attempt)
    catch e
        _stop!(guard)
        e isa TaskFailedException && e.task === attempt && throw(e.task.exception)
        rethrow()
    end
    return nothing
end

# Fetch `url` into `path` in bounded Range requests of `chunk_bytes`, resuming
# a `<path>.partial` left by an earlier attempt. HTTP.jl's read timeout bounds
# a whole request, so one request per chunk keeps a transfer of hours inside
# the policy's timeouts, and a dropped connection costs one chunk, retried on
# the policy's schedule. A server that ignores the range (200) streams the
# whole body in one request; 404 returns `found = false` with nothing
# written; 416 past the end means the partial file is already complete.
# The body is read at no more than the policy's `max_download_rate`. With
# `download_connections > 1`, once a 206 has named the total length the rest
# is fetched on that many connections (`_download_parallel!`). Progress is
# logged every `progress_s` seconds.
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
                    try_headers === nothing || (resp_headers = try_headers)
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
    if !found
        rm(tmp; force = true)
        return (; found = false, headers = resp_headers)
    end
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
# block, and no connection begins another try.
# `progress` is called with the length of `tmp` after each append.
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
    # The shared state below changes only under `cond`'s lock.
    cond = Threads.Condition()
    fetched = Dict{Int,Vector{UInt8}}()
    next = Ref(1)                       # the next chunk to claim
    written = Ref(0)                    # chunks appended to `tmp`
    failure = Ref{Any}(nothing)         # the first error, rethrown below
    # Flagged with `failure`: connections stop retrying, and what a request in
    # flight still receives is refused. The flag is set and the guard's lock
    # not awaited: a connection writes to memory that the transfer drops.
    guard = _WriteGuard()
    function connection(cpolicy::RestPolicy)
        try
            while true
                k = 0
                @lock cond begin
                    (failure[] === nothing && next[] <= length(starts)) || break
                    k = next[]
                    next[] += 1
                    while k - written[] > window && failure[] === nothing
                        wait(cond)
                    end
                    failure[] === nothing || break
                end
                a = starts[k]
                chunk = _fetch_range(
                    url,
                    a,
                    min(a + chunk_bytes, total) - 1,
                    cpolicy,
                    rate;
                    guard,
                )
                @lock cond begin
                    fetched[k] = chunk
                    notify(cond)
                end
            end
        catch e
            _lock_through_interrupts(cond) do
                guard.stopped[] = true
                failure[] === nothing && (failure[] = e)
                notify(cond)
            end
        end
        return nothing
    end
    try
        for _ in 1:min(n, length(starts))
            cpolicy = _own_rng(policy)        # drawn here, before any connection runs
            Threads.@spawn connection(cpolicy)
        end
        for k in eachindex(starts)
            chunk = @lock cond begin
                while !haskey(fetched, k)
                    failure[] === nothing || throw(failure[])
                    wait(cond)
                end
                pop!(fetched, k)
            end
            open(f -> write(f, chunk), tmp, "a")
            @lock cond begin
                written[] = k
                notify(cond)
            end
            progress(starts[k] + length(chunk))
        end
    catch e
        _lock_through_interrupts(cond) do
            guard.stopped[] = true
            failure[] === nothing && (failure[] = e)
            notify(cond)
        end
        rethrow()
    end
    return nothing
end

# Bytes `a:b` of `url` at no more than `rate` bytes per second, in one Range
# request retried on the policy's schedule from the last byte received. Only a
# 206 that starts where asked is accepted. Under a stopped `guard` it begins no
# further try, and a request in flight is refused its next block. Each try
# writes to the chunk's buffer under a guard of its own, stopped when the try
# ends, as in `_download_resumable`: a request left running after its try timed
# out adds nothing once the next try has read where to resume.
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
            tguard = _child(guard)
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
                        if resp.status == 206
                            start =
                                _content_range_start(HTTP.header(resp, "Content-Range", ""))
                            start == from && _paced_copy!(buf, http, rate; guard = tguard)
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

# Copy a response body to `io` at no more than `rate` bytes per second,
# measured from the start of the request: whenever the bytes received run
# ahead of that schedule the reader sleeps, and TCP flow control holds the
# sender back. Pacing per request means a stall or a retry backoff earns no
# burst afterwards. Under a `guard`, each write reaches `io` under its lock,
# and none is made once the guard is stopped.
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
            _guarded(() -> _write_through(io, data), guard)
        if isfinite(rate)
            ahead = n / rate - (time() - t0)
            ahead > 0 && sleep(ahead)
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
