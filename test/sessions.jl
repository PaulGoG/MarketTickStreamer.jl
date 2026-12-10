@testset "close guard + disk guard" begin
    s = LiveSession(
        Channel{Trade}(1),
        Threads.Atomic{Bool}(false),
        Ref{Any}(nothing),
        Ref((; ticks = 0, frames = 0, reconnects = 0)),
    )
    t = schedule_close_stop!(s, now_ns() + 300_000_000; grace_s = 0.0)   # closes in 0.3 s
    wait(t)
    @test s.stop[]
    close(s.channel)       # no producer here to close it
    @test free_disk_gb(pwd()) > 0.0
    # feed delay drives the delayed-tape market-hours guard shifts
    mk_provider(feed) = AlpacaProvider(MOCK_KEY, MOCK_SECRET, feed, "", "", "")
    @test MarketTickStreamer.feed_delay_ns(mk_provider("iex")) == 0
    @test MarketTickStreamer.feed_delay_ns(mk_provider("delayed_sip")) ==
          900 * MarketTickStreamer.NS_PER_SEC
end

@testset "backfill: per-day loop, page streaming, resume, feed naming" begin
    mktempdir() do dir
        ws_port, rest_port = freeport(9251), freeport(9271)
        hits = Ref(0)
        ws, _ = start_mock_ws(MockPlan([[]]); port = ws_port)
        rest = start_mock_rest(; port = rest_port, hits)
        try
            cfg = load_config(mock_config_toml(dir; ws_port, rest_port))
            p = AlpacaProvider(cfg, MOCK_KEY, MOCK_SECRET)
            processed = run_backfill(cfg; provider = p)
            @test length(processed) == 2                 # AAPL + MSFT, one day
            @test hits[] > 0
            # session id carries the backfill feed (sip), not the live feed
            raws = filter(f -> startswith(f, "backfill_alpaca_sip_"), readdir(cfg.raw_dir))
            @test !isempty(raws)
            # resume: a second run skips fully-processed (symbol, day) pairs
            h1 = hits[]
            processed2 = run_backfill(cfg; provider = p)
            @test isempty(processed2)
            @test hits[] == h1                           # no REST traffic at all
            # sidecars: completed status, backfill session id
            metas = filter(endswith(".meta.toml"), readdir(cfg.raw_dir))
            @test length(metas) == 2                     # one per run (2nd wrote no raw)
            m = TOML.parsefile(joinpath(cfg.raw_dir, sort(metas)[1]))
            @test m["session"]["status"] == "completed"
        finally
            close(ws)
            close(rest)
        end
    end
end

@testset "backfill: a killed run resumes from what was compacted" begin
    mktempdir() do dir
        # Two trading days, one symbol. The mock serves the first day's two
        # pages and then refuses, so day one completes and day two dies
        # mid-download, as a multi-hour download does when it is killed.
        rest_port = freeport(9771)
        hits = Ref(0)
        rest = start_mock_rest(; port = rest_port, hits, fail_after = 2)
        cfg = load_config(
            mock_config_toml(
                dir;
                ws_port = rest_port,
                rest_port,
                symbols = ["AAPL"],
                start_date = "2026-07-29",
                end_date = "2026-07-30",
            ),
        )
        p = AlpacaProvider(cfg, MOCK_KEY, MOCK_SECRET)
        try
            @test_throws Exception run_backfill(cfg; provider = p)
            # The completed day is compacted the moment it finishes; the
            # interrupted one is not, which is exactly what resume reads.
            @test isfile(joinpath(cfg.processed_dir, "AAPL", "2026-07-29.csv"))
            @test !isfile(joinpath(cfg.processed_dir, "AAPL", "2026-07-30.csv"))
            @test hits[] == 3                       # two pages, then the refusal
            # The sidecar of a run that died says so, and pins its environment.
            meta = TOML.parsefile(
                only(filter(endswith(".meta.toml"), readdir(cfg.raw_dir; join = true))),
            )
            @test meta["session"]["status"] == "failed"
            manifest = meta["provenance"]["manifest"]
            @test !isempty(manifest)
            @test isfile(joinpath(cfg.raw_dir, manifest))
            # No zero-byte stub left behind by the day that wrote nothing.
            @test all(
                f -> filesize(f) > 0,
                filter(endswith(".jsonl"), readdir(cfg.raw_dir; join = true)),
            )
        finally
            close(rest)
        end

        # A healthy server, same data tree: the finished day is skipped and
        # only the missing one is fetched.
        rest_port2 = freeport(9791)
        hits2 = Ref(0)
        rest2 = start_mock_rest(; port = rest_port2, hits = hits2)
        try
            cfg2 = load_config(
                mock_config_toml(
                    dir;
                    ws_port = rest_port2,
                    rest_port = rest_port2,
                    symbols = ["AAPL"],
                    start_date = "2026-07-29",
                    end_date = "2026-07-30",
                ),
            )
            p2 = AlpacaProvider(cfg2, MOCK_KEY, MOCK_SECRET)
            processed = run_backfill(cfg2; provider = p2)
            @test hits2[] == 2                      # one day only, two pages
            @test length(processed) == 1
            @test isfile(joinpath(cfg2.processed_dir, "AAPL", "2026-07-30.csv"))
            # Both days are now present, each filed under its own date.
            @test length(readdir(joinpath(cfg2.processed_dir, "AAPL"))) == 2
        finally
            close(rest2)
        end
    end
end

# A lock that, the first time it is taken, sends the process the interrupt
# signal and keeps its taker running for a while: the signal finds the task
# between the taking of the lock and whatever its caller does next.
struct SignalingLock <: Base.AbstractLock
    inner::ReentrantLock
    armed::Base.RefValue{Bool}
end
after_taking(l::SignalingLock) = l.armed[] && (l.armed[] = false; signal_and_stay_busy())
Base.lock(l::SignalingLock) = (lock(l.inner); after_taking(l); nothing)
function Base.trylock(l::SignalingLock)
    ok = trylock(l.inner)
    ok && after_taking(l)
    return ok
end
Base.unlock(l::SignalingLock) = unlock(l.inner)

@testset "REST policy: timeouts and transport retry" begin
    @test MarketTickStreamer.RestPolicy() == MarketTickStreamer.RestPolicy(30, 10, 5)
    @test_throws ArgumentError MarketTickStreamer.RestPolicy(0, 10, 5)
    @test_throws ArgumentError MarketTickStreamer.RestPolicy(30, 0, 5)
    @test_throws ArgumentError MarketTickStreamer.RestPolicy(30, 10, -1)
    @test_throws ArgumentError MarketTickStreamer.RestPolicy(
        30,
        10,
        5;
        max_download_rate = 0,
    )
    @test MarketTickStreamer.RestPolicy(30, 10, 5; max_download_rate = 1e6) !=
          MarketTickStreamer.RestPolicy()
    for n in (0, 9)
        @test_throws ArgumentError MarketTickStreamer.RestPolicy(
            30,
            10,
            5;
            download_connections = n,
        )
    end
    @test MarketTickStreamer.RestPolicy(30, 10, 5; download_connections = 3) !=
          MarketTickStreamer.RestPolicy()
    # A server that accepts the request and goes silent once, then answers.
    port = freeport(8961)
    hits = Threads.Atomic{Int}(0)
    server = HTTP.serve!("127.0.0.1", port; verbose = false) do _
        Threads.atomic_add!(hits, 1) == 0 && sleep(3.0)   # returns the old value
        return HTTP.Response(200, "ok")
    end
    try
        policy = MarketTickStreamer.RestPolicy(1, 1, 2)
        resp = MarketTickStreamer._get_with_retry(
            "http://127.0.0.1:$port/x",
            Pair{String,String}[];
            policy,
        )
        @test String(resp.body) == "ok"
        @test hits[] == 2
    finally
        close(server)
    end
    # Nothing listening: retried, then the transport error surfaces.
    dead = freeport(8971)
    t0 = time()
    @test_throws HTTP.ConnectError MarketTickStreamer._get_with_retry(
        "http://127.0.0.1:$dead/x",
        Pair{String,String}[];
        policy = MarketTickStreamer.RestPolicy(1, 1, 1),
    )
    @test time() - t0 >= 0.5                     # one backoff was taken
    # A negative Retry-After falls back to the backoff schedule instead of
    # reaching `sleep` as a negative duration.
    port = freeport(8966)
    hits429 = Threads.Atomic{Int}(0)
    server = HTTP.serve!("127.0.0.1", port; verbose = false) do _
        Threads.atomic_add!(hits429, 1) == 0 &&
            return HTTP.Response(429, ["Retry-After" => "-1"], "slow down")
        return HTTP.Response(200, "ok")
    end
    try
        policy = MarketTickStreamer.RestPolicy(1, 1, 2)
        resp = MarketTickStreamer._get_with_retry(
            "http://127.0.0.1:$port/x",
            Pair{String,String}[];
            policy,
        )
        @test resp.status == 200
    finally
        close(server)
    end
    # A Retry-After beyond ten minutes is not waited out inside a request.
    port = freeport(8961)
    server = HTTP.serve!("127.0.0.1", port; verbose = false) do _
        HTTP.Response(429, ["Retry-After" => "601"], "banned")
    end
    try
        t0 = time()
        @test_throws HTTP.StatusError MarketTickStreamer._get_with_retry(
            "http://127.0.0.1:$port/x",
            Pair{String,String}[];
            policy = MarketTickStreamer.RestPolicy(1, 1, 2),
        )
        @test time() - t0 < 5
    finally
        close(server)
    end
    # A request whose caller reads the status itself: a retryable status is
    # retried and then thrown with the method and the target of the request;
    # any other status comes back as a response, 404 included.
    port = freeport(8976)
    seen = Tuple{String,String}[]
    server = HTTP.serve!("127.0.0.1", port; verbose = false) do req
        push!(seen, (String(req.method), String(req.target)))
        startswith(req.target, "/gone") && return HTTP.Response(404)
        req.target == "/down" && return HTTP.Response(503)
        length(seen) == 1 && return HTTP.Response(503)
        return HTTP.Response(200)
    end
    try
        policy = MarketTickStreamer.RestPolicy(1, 1, 1)
        request(method, path; kw...) = MarketTickStreamer._request_with_retry(
            method,
            "http://127.0.0.1:$port$path",
            policy;
            kw...,
        )
        @test request("HEAD", "/file").status == 200          # 503, then 200
        @test seen == [("HEAD", "/file"), ("HEAD", "/file")]
        empty!(seen)
        @test request("HEAD", "/gone").status == 404          # returned, not thrown
        @test request("GET", "/gone"; query = ["date" => "20251209"]).status == 404
        @test seen == [("HEAD", "/gone"), ("GET", "/gone?date=20251209")]
        empty!(seen)
        err = try
            request("HEAD", "/down")
        catch e
            e
        end
        @test err isa HTTP.StatusError && err.status == 503
        @test err.method == "HEAD" && err.target == "http://127.0.0.1:$port/down"
        @test length(seen) == 2                               # one retry, then thrown
    finally
        close(server)
    end
    # An interrupt that arrives inside a request comes out of HTTP.jl wrapped
    # as a transport error. It is rethrown as itself, not retried.
    calls = Ref(0)
    @test_throws InterruptException MarketTickStreamer._with_retry(
        MarketTickStreamer.RestPolicy(1, 1, 3),
    ) do
        calls[] += 1
        throw(HTTP.RequestError(HTTP.Request("GET", "/x"), InterruptException()))
    end
    @test calls[] == 1
    # A failure of the package's own raised in a handler (a write the disk
    # cannot take) arrives wrapped the same way. It is thrown as raised, not
    # retried.
    calls = Ref(0)
    err = try
        MarketTickStreamer._with_retry(MarketTickStreamer.RestPolicy(1, 1, 3)) do
            calls[] += 1
            throw(
                HTTP.RequestError(HTTP.Request("GET", "/x"), ResourceError(:disk, "full")),
            )
        end
        nothing
    catch e
        e
    end
    @test err isa ResourceError && err.resource === :disk && err.msg == "full"
    @test calls[] == 1
    # Under a `stopped` predicate no try begins once it is true.
    calls = Ref(0)
    @test_throws InterruptException MarketTickStreamer._with_retry(
        MarketTickStreamer.RestPolicy(1, 1, 3);
        stopped = () -> true,
    ) do
        calls[] += 1
    end
    @test calls[] == 0
    # A failure that would be retried is not once the predicate is true, and
    # leaves no record.
    calls = Ref(0)
    flag = Threads.Atomic{Bool}(false)
    logger = Test.TestLogger()
    err = try
        Base.CoreLogging.with_logger(logger) do
            MarketTickStreamer._with_retry(
                MarketTickStreamer.RestPolicy(1, 1, 3);
                stopped = () -> flag[],
            ) do
                calls[] += 1
                flag[] = true
                throw(Base.IOError("broken", 0))
            end
        end
    catch e
        e
    end
    @test err isa InterruptException && calls[] == 1 && isempty(logger.logs)
    # A failure that is not retried is thrown as raised, stopped or not.
    flag = Threads.Atomic{Bool}(false)
    # Caught by hand here and in the two cases after the next: `@test_throws`
    # rethrows an `InterruptException` it did not expect, which would end the
    # testset instead of failing the case.
    err = try
        MarketTickStreamer._with_retry(
            MarketTickStreamer.RestPolicy(1, 1, 3);
            stopped = () -> flag[],
        ) do
            flag[] = true
            throw(ArgumentError("refused"))
        end
    catch e
        e
    end
    @test err isa ArgumentError
    # While the predicate is false the schedule is the usual one: one retry,
    # one record.
    calls = Ref(0)
    logger = Test.TestLogger()
    value = Base.CoreLogging.with_logger(logger) do
        MarketTickStreamer._with_retry(
            MarketTickStreamer.RestPolicy(1, 1, 3);
            stopped = () -> false,
        ) do
            (calls[] += 1) == 1 && throw(Base.IOError("broken", 0))
            :value
        end
    end
    @test value === :value && calls[] == 2 && length(logger.logs) == 1
    # On the last allowed try the failure is thrown as raised, stopped or not.
    flag = Threads.Atomic{Bool}(false)
    err = try
        MarketTickStreamer._with_retry(
            MarketTickStreamer.RestPolicy(1, 1, 0);
            stopped = () -> flag[],
        ) do
            flag[] = true
            throw(Base.IOError("broken", 0))
        end
    catch e
        e
    end
    @test err isa Base.IOError
    # So is a status whose Retry-After exceeds ten minutes, which is never
    # waited out.
    flag = Threads.Atomic{Bool}(false)
    err = try
        MarketTickStreamer._with_retry(
            MarketTickStreamer.RestPolicy(1, 1, 3);
            stopped = () -> flag[],
        ) do
            flag[] = true
            throw(
                HTTP.StatusError(
                    429,
                    "GET",
                    "/x",
                    HTTP.Response(429, ["Retry-After" => "601"]),
                ),
            )
        end
    catch e
        e
    end
    @test err isa HTTP.StatusError
    # Under a predicate that stays false a host's Retry-After is waited out in
    # full.
    calls = Ref(0)
    t0 = time()
    value = Base.CoreLogging.with_logger(Base.CoreLogging.NullLogger()) do
        MarketTickStreamer._with_retry(
            MarketTickStreamer.RestPolicy(1, 1, 3);
            stopped = () -> false,
        ) do
            (calls[] += 1) == 1 && throw(
                HTTP.StatusError(
                    429,
                    "GET",
                    "/x",
                    HTTP.Response(429, ["Retry-After" => "1.0"]),
                ),
            )
            :value
        end
    end
    @test value === :value && calls[] == 2 && time() - t0 >= 1.0
    # A backoff under way ends with the stop: 30 s of Retry-After are not
    # waited out.
    calls = Ref(0)
    flag = Threads.Atomic{Bool}(false)
    waiter = Base.CoreLogging.with_logger(Base.CoreLogging.NullLogger()) do
        @async MarketTickStreamer._with_retry(
            MarketTickStreamer.RestPolicy(1, 1, 3);
            stopped = () -> flag[],
        ) do
            calls[] += 1
            throw(
                HTTP.StatusError(
                    429,
                    "GET",
                    "/x",
                    HTTP.Response(429, ["Retry-After" => "30"]),
                ),
            )
        end
    end
    sleep(0.5)
    @test !istaskdone(waiter)
    flag[] = true
    @test timedwait(() -> istaskdone(waiter), 5.0) === :ok
    @test waiter.exception isa InterruptException && calls[] == 1
    # A Retry-After shorter than the predicate's poll is waited one poll, not
    # the schedule's delay of half a second or more. The wait is timed from
    # the failed try to the return, on the second of two passes: the first
    # compiles.
    waited = Inf
    for _ in 1:2
        calls = Ref(0)
        failed_at = Ref(0.0)
        value = Base.CoreLogging.with_logger(Base.CoreLogging.NullLogger()) do
            MarketTickStreamer._with_retry(
                MarketTickStreamer.RestPolicy(1, 1, 3);
                stopped = () -> false,
            ) do
                if (calls[] += 1) == 1
                    failed_at[] = time()
                    throw(
                        HTTP.StatusError(
                            429,
                            "GET",
                            "/x",
                            HTTP.Response(429, ["Retry-After" => "0"]),
                        ),
                    )
                end
                :value
            end
        end
        waited = time() - failed_at[]
        @test value === :value && calls[] == 2
    end
    @test waited < 0.5
    # A failure thrown into a task that waits out a backoff is passed on as
    # raised and not retried, transient though it is.
    calls = Ref(0)
    waiter = Base.CoreLogging.with_logger(Base.CoreLogging.NullLogger()) do
        @async MarketTickStreamer._with_retry(
            MarketTickStreamer.RestPolicy(1, 1, 3);
            stopped = () -> false,
        ) do
            calls[] += 1
            throw(
                HTTP.StatusError(
                    429,
                    "GET",
                    "/x",
                    HTTP.Response(429, ["Retry-After" => "30"]),
                ),
            )
        end
    end
    sleep(0.5)
    @test !istaskdone(waiter)
    istaskdone(waiter) ||
        schedule(waiter, Base.IOError("thrown into the backoff", 0); error = true)
    @test timedwait(() -> istaskdone(waiter), 5.0) === :ok
    @test waiter.exception isa Base.IOError && calls[] == 1
    # A chunk's timeout: the policy's timeout plus 1.25 times the transfer
    # at the slower of 50 kB/s and the cap, 30 + ceil(1.25 × 5) s here.
    @test MarketTickStreamer._chunk_timeout(
        MarketTickStreamer.RestPolicy(30, 10, 0),
        100_000;
        rate = 20_000.0,
    ) == 37
    # Backoff jitter is a deterministic function of the seed, within
    # [0.5, 1.5) of the capped exponential.
    d = [MarketTickStreamer._backoff_delay(Xoshiro(7), 1.0, k, 60.0) for k in 0:5]
    @test d == [MarketTickStreamer._backoff_delay(Xoshiro(7), 1.0, k, 60.0) for k in 0:5]
    @test all(0.5 * 2.0^k <= d[k+1] < 1.5 * 2.0^k for k in 0:5)
    @test 30.0 <= MarketTickStreamer._backoff_delay(Xoshiro(7), 1.0, 20, 60.0) < 90.0
    # A provider built from a configuration carries its [rest] table, and
    # its generator is seeded from [rng] seed.
    mktempdir() do dir
        p = joinpath(dir, "c.toml")
        write(
            p,
            "[stream]\nsymbols = [\"A\"]\n[rng]\nseed = 5\n[rest]\nrequest_timeout_s = 7\nmax_retries = 0\n",
        )
        cfg = load_config(p)
        prov = AlpacaProvider(cfg, "k", "s")
        @test prov.rest == MarketTickStreamer.RestPolicy(7, 10, 0)
        @test rand(MarketTickStreamer.RestPolicy(cfg).rng) ==
              rand(MarketTickStreamer.RestPolicy(cfg).rng)
        @test rand(MarketTickStreamer.RestPolicy(cfg).rng) != rand(Xoshiro(5))
    end
    @test AlpacaProvider("k", "s", "iex", "a", "b", "c").rest ==
          MarketTickStreamer.RestPolicy()
    # A request is sent from a task of the default pool: its value comes back,
    # its failure is thrown as raised, and an interrupt in the caller's wait is
    # thrown at once while the request runs on.
    @test MarketTickStreamer._in_default_pool(() -> 42) == 42
    @test MarketTickStreamer._in_default_pool(() -> Threads.threadpool(current_task())) ===
          :default
    @test_throws ArgumentError MarketTickStreamer._in_default_pool(
        () -> throw(ArgumentError("refused")),
    )
    started = Threads.Atomic{Bool}(false)
    release = Base.Event()
    done = Threads.Atomic{Bool}(false)
    caller = @async MarketTickStreamer._in_default_pool() do
        started[] = true
        wait(release)
        done[] = true
        1
    end
    # bounded, so that a call that never runs `f` fails instead of hanging
    @test timedwait(() -> started[], 10.0) === :ok
    istaskdone(caller) || schedule(caller, InterruptException(); error = true)
    # bounded as well: a call that held the interrupt back until `f` returned
    # fails here instead of hanging the suite
    t = @elapsed ended = timedwait(() -> istaskdone(caller), 10.0)
    @test ended === :ok && t < 1.0
    @test !done[]
    notify(release)
    err = try
        fetch(caller)
        nothing
    catch e
        e
    end
    @test err isa TaskFailedException && err.task.exception isa InterruptException
    for _ in 1:50
        done[] && break
        sleep(0.02)
    end
    @test done[]
    # A lock taken through interrupts: the interrupt is held back until the lock
    # is free, the body runs with the lock held (`ran` records that), and the
    # interrupt is thrown after the release.
    l = ReentrantLock()
    held = Base.Event()
    release = Base.Event()
    holder = Threads.@spawn lock(l) do
        notify(held)
        wait(release)
    end
    wait(held)
    ran = Threads.Atomic{Bool}(false)
    waiter =
        @async MarketTickStreamer._lock_through_interrupts(() -> (ran[] = islocked(l)), l)
    sleep(0.2)
    istaskdone(waiter) || schedule(waiter, InterruptException(); error = true)
    sleep(0.2)
    @test !istaskdone(waiter) && !ran[]
    notify(release)
    # bounded: a call that never returned fails here instead of hanging the suite
    @test timedwait(() -> istaskdone(waiter), 10.0) === :ok
    @test waiter.exception isa InterruptException
    @test ran[]
    @test !islocked(l)
    wait(holder)
    @test MarketTickStreamer._lock_through_interrupts(() -> :value, ReentrantLock()) ===
          :value
    # A failure of the body is thrown as raised, the lock released; an
    # interrupt the body throws itself is thrown on, the body having run once.
    l = ReentrantLock()
    @test_throws ArgumentError MarketTickStreamer._lock_through_interrupts(
        () -> throw(ArgumentError("refused")),
        l,
    )
    @test !islocked(l)
    runs = Ref(0)
    @test_throws InterruptException MarketTickStreamer._lock_through_interrupts(
        () -> (runs[] += 1; throw(InterruptException())),
        l,
    )
    @test runs[] == 1 && !islocked(l)
    # A wait for a change of what a lock protects, as a parallel download
    # waits for a chunk: the look is repeated under the lock until it returns
    # something other than `nothing`.
    l = ReentrantLock()
    looks = Ref(0)
    answer = MarketTickStreamer._poll_under(l) do
        looks[] += 1
        islocked(l) || error("looked without the lock")
        looks[] >= 3 ? :ready : nothing
    end
    @test answer === :ready
    @test looks[] == 3 && !islocked(l)
    # `false` is an answer and ends the wait.
    @test MarketTickStreamer._poll_under(() -> false, l) === false
    # The lock is free between two looks: another task takes it, changes what
    # it protects, and the wait ends with what the next look returns.
    ready = Ref(false)
    waiter = @async MarketTickStreamer._poll_under(() -> ready[] ? :go : nothing, l)
    sleep(0.1)
    @test !istaskdone(waiter)
    took = timedwait(() -> trylock(l), 5.0) === :ok
    @test took
    ready[] = true
    took && unlock(l)
    @test timedwait(() -> istaskdone(waiter), 10.0) === :ok
    @test (istaskdone(waiter) ? fetch(waiter) : nothing) === :go
    # A failure of the look is thrown as raised, the lock free.
    @test_throws ArgumentError MarketTickStreamer._poll_under(
        () -> throw(ArgumentError("refused")),
        l,
    )
    @test !islocked(l)
    # An interrupt in the pause between two looks ends the wait with the lock
    # free, and nothing looks again.
    polled = Threads.Atomic{Int}(0)
    waiter = @async MarketTickStreamer._poll_under(
        () -> (Threads.atomic_add!(polled, 1); nothing),
        l,
    )
    sleep(0.2)
    istaskdone(waiter) || schedule(waiter, InterruptException(); error = true)
    @test timedwait(() -> istaskdone(waiter), 10.0) === :ok
    @test waiter.exception isa InterruptException
    settled = polled[]
    sleep(0.1)
    @test settled > 1 && polled[] == settled && !islocked(l)
    # Two interrupts while the lock is awaited: both are held back, and the
    # body runs once.
    l = ReentrantLock()
    held = Base.Event()
    release = Base.Event()
    holder = Threads.@spawn lock(l) do
        notify(held)
        wait(release)
    end
    wait(held)
    runs = Threads.Atomic{Int}(0)
    waiter = @async MarketTickStreamer._lock_through_interrupts(
        () -> Threads.atomic_add!(runs, 1),
        l,
    )
    for _ in 1:2
        sleep(0.2)
        istaskdone(waiter) || schedule(waiter, InterruptException(); error = true)
    end
    sleep(0.2)
    @test !istaskdone(waiter) && runs[] == 0
    notify(release)
    @test timedwait(() -> istaskdone(waiter), 10.0) === :ok
    @test waiter.exception isa InterruptException
    @test runs[] == 1 && !islocked(l)
    wait(holder)
    # An interrupt taken while the lock is awaited is not lost to a failure of
    # the body: it is thrown in place of that failure, the body having run
    # once.
    l = ReentrantLock()
    held = Base.Event()
    release = Base.Event()
    holder = Threads.@spawn lock(l) do
        notify(held)
        wait(release)
    end
    wait(held)
    runs = Threads.Atomic{Int}(0)
    waiter = @async MarketTickStreamer._lock_through_interrupts(l) do
        Threads.atomic_add!(runs, 1)
        throw(ArgumentError("refused"))
    end
    sleep(0.2)
    istaskdone(waiter) || schedule(waiter, InterruptException(); error = true)
    sleep(0.2)
    @test !istaskdone(waiter) && runs[] == 0
    notify(release)
    @test timedwait(() -> istaskdone(waiter), 10.0) === :ok
    @test waiter.exception isa InterruptException
    @test runs[] == 1 && !islocked(l)
    wait(holder)
    # An interrupt signal that arrives right after the lock is taken, or while
    # the body runs, is held back until the body has run and the lock is
    # released: the lock is not left held and the body is not cut short. The
    # task raises the signal itself at those two points and stays busy. Julia
    # delivers it to the task running on the first thread: this one, with or
    # without an interactive thread, as long as it runs there.
    if Sys.isunix() && Threads.threadid() == 1
        Base.exit_on_sigint(false)
        sl = SignalingLock(ReentrantLock(), Ref(true))
        runs = Ref(0)
        # Set once the call has returned: a signal that reached the task only
        # afterwards, in the sleep, was not held back by the call.
        returned = Ref(false)
        outcome = try
            MarketTickStreamer._lock_through_interrupts(() -> (runs[] += 1), sl)
            returned[] = true
            sleep(5.0)                  # a signal not delivered yet is thrown here
            :none
        catch e
            e
        end
        @test outcome isa InterruptException && !returned[]
        @test runs[] == 1
        # free for another task: not held once more than it was released
        @test fetch(Threads.@spawn (trylock(sl.inner) && (unlock(sl.inner); true)))
        finished = Ref(false)
        returned[] = false
        outcome = try
            MarketTickStreamer._lock_through_interrupts(ReentrantLock()) do
                signal_and_stay_busy()
                finished[] = true
            end
            returned[] = true
            sleep(5.0)
            :none
        catch e
            e
        end
        @test outcome isa InterruptException && !returned[]
        @test finished[]
    else
        @test_skip "an interrupt signal held back while a lock is taken and its body runs: the test task is not on the first thread of a Unix process"
    end
end

@testset "logging is scoped to the session" begin
    ws_port, rest_port = freeport(8981), freeport(8991)
    rest = start_mock_rest(; port = rest_port, trades_per_page = 3)
    try
        mktempdir() do dir
            cfg = load_config(
                mock_config_toml(
                    dir;
                    ws_port,
                    rest_port,
                    symbols = ["AAPL"],
                    log_to_file = true,
                ),
            )
            provider = withenv("ALPACA_API_KEY_ID" => "k", "ALPACA_SECRET_KEY" => "s") do
                MarketTickStreamer.make_provider(Val(:alpaca), cfg)
            end
            @test provider.key == "k" && provider.secret == "s"
            before = Base.CoreLogging.global_logger()
            run_backfill(cfg; provider)
            @test Base.CoreLogging.global_logger() === before
            logs = filter(endswith(".log"), readdir(cfg.log_dir; join = true))
            @test length(logs) == 1
            # The handle was closed with the session.
            if Sys.islinux()
                open_fds = [
                    try
                        readlink(f)
                    catch
                        ""
                    end for f in readdir("/proc/self/fd"; join = true)
                ]
                @test !(only(logs) in open_fds)
            end
        end
    finally
        close(rest)
    end
    # The shutdown flag belongs to one session: muting HTTP teardown noise
    # in one leaves another session's records alone.
    mktempdir() do dir
        p = joinpath(dir, "c.toml")
        write(
            p,
            "[stream]\nsymbols = [\"A\"]\n[logging]\nlevel = \"info\"\nlog_dir = \"logs\"\n",
        )
        cfg = load_config(p)
        stopping, running = Threads.Atomic{Bool}(true), Threads.Atomic{Bool}(false)
        la, ioa = setup_logging(cfg; session_id = "a", shutting_down = stopping)
        lb, iob = setup_logging(cfg; session_id = "b", shutting_down = running)
        redirect_stderr(devnull) do
            for logger in (la, lb)
                Base.CoreLogging.with_logger(logger) do
                    @warn "socket teardown" _module = HTTP
                    @warn "own record"
                end
            end
            # Terminal control sequences never reach the log file.
            Base.CoreLogging.with_logger(lb) do
                @info "color \e[31mred\e[0m" note = "\e[1mbold\e[0m"
            end
        end
        close(ioa)
        close(iob)
        a = read(joinpath(cfg.log_dir, "a.log"), String)
        b = read(joinpath(cfg.log_dir, "b.log"), String)
        @test !occursin("socket teardown", a) && occursin("own record", a)
        @test occursin("socket teardown", b) && occursin("own record", b)
        @test occursin("color red", b) && occursin("note=bold", b)
        @test !occursin("\e[", b)
    end
    # An (exception, backtrace) pair is logged to file as its message, on one line.
    let err = try
            error("boom\nsecond line")
        catch e
            (e, catch_backtrace())
        end
        @test MarketTickStreamer._log_value(err) == "boom second line"
        @test MarketTickStreamer._log_value(3) == "3"
    end
end

@testset "alpaca REST: clock + paginated historical trades" begin
    rest_port = freeport(8931)
    rest = start_mock_rest(; port = rest_port, trades_per_page = 3)
    try
        p = AlpacaProvider(
            MOCK_KEY,
            MOCK_SECRET,
            "iex",
            "http://127.0.0.1:$rest_port",
            "http://127.0.0.1:$rest_port",
            "ws://127.0.0.1:$rest_port/v2",
        )
        clock = market_clock(p)
        @test clock.is_open
        # The condition decoder is per tape, which is why it is fetched.
        cmap = condition_map(p; tape = "A")
        @test cmap["@"] == "Regular Sale"
        @test haskey(cmap, "B")                        # CTA average price
        @test haskey(condition_map(p; tape = "C"), "I")
        @test_throws ArgumentError condition_map(p; ticktype = "bars")
        r = historical_trades(
            p,
            "AAPL",
            Date(2026, 7, 29),
            Date(2026, 7, 29);
            page_limit = 3,
            rate_sleep_s = 0.0,
        )
        trades = r.trades
        @test length(trades) == 6 && r.prints == 6     # two pages followed
        @test all(t -> t.symbol == "AAPL", trades)
        @test all(t -> t.recv_ns == 0, trades)         # backfill marker
        @test trades[1].time_ns % 10 == 9              # nanosecond digit survived
    finally
        close(rest)
    end
end

@testset "session envelope: an interrupt in a task the body waits on; resume by symbol" begin
    mktempdir() do dir
        cfg = load_config(mock_config_toml(dir; ws_port = 9999, rest_port = 9998))
        # The interrupt arrives as the task's failure, and is one all the same.
        sid = "wrapped_interrupt"
        out = MarketTickStreamer._with_session(cfg, sid; result = String[]) do _
            fetch(Threads.@spawn throw(InterruptException()))
        end
        @test out == String[]
        meta = TOML.parsefile(joinpath(cfg.raw_dir, "$sid.meta.toml"))
        @test meta["session"]["status"] == "interrupted"
        @test !isfile(joinpath(cfg.data_dir, ".session.lock"))
        # The sidecar says `running` before the body runs.
        seen = MarketTickStreamer._with_session(cfg, "running_sidecar") do summary
            TOML.parsefile(summary.meta_path)["session"]["status"]
        end
        @test seen == "running"
        # A failure the body recorded survives the interrupt that follows it;
        # the interrupt is still absorbed and the session's result returned.
        status_of(id) =
            TOML.parsefile(joinpath(cfg.raw_dir, "$id.meta.toml"))["session"]["status"]
        out = MarketTickStreamer._with_session(
            cfg,
            "failed_then_interrupted";
            result = :partial,
        ) do summary
            summary.status = "failed"
            throw(InterruptException())
        end
        @test out === :partial
        @test status_of("failed_then_interrupted") == "failed"
        # The envelope lists the session's parts once: the summary holds what
        # the sidecar records, and a capture reports from the summary alone.
        kept = Ref{Any}(nothing)
        MarketTickStreamer._with_session(cfg, "listed") do summary
            kept[] = summary
            touch(joinpath(cfg.raw_dir, "listed_part001.jsonl"))
        end
        listed = TOML.parsefile(joinpath(cfg.raw_dir, "listed.meta.toml"))["session"]
        @test basename.(kept[].raw_files) == listed["raw_files"] == ["listed_part001.jsonl"]
        kept[].status, kept[].ticks = "failed", 7
        @test MarketTickStreamer._capture_result(kept[]) ==
              (; ticks = 7, raw_files = kept[].raw_files, status = "failed")
        @test MarketTickStreamer._capture_result(nothing) ==
              (; ticks = 0, raw_files = String[], status = "interrupted")
        @test only(
            Base.return_types(
                MarketTickStreamer._run_stream,
                (Config, String, Nothing, Threads.Atomic{Bool}),
            ),
        ) == @NamedTuple{ticks::Int, raw_files::Vector{String}, status::String}
        # An interrupt thrown directly, with no status set, is recorded as one.
        out = MarketTickStreamer._with_session(
            cfg,
            "interrupted_directly";
            result = :partial,
        ) do _
            throw(InterruptException())
        end
        @test out === :partial
        @test status_of("interrupted_directly") == "interrupted"
        # `resume` finds a day under the symbol as the adapter files it.
        day = Date(2026, 7, 29)
        mkpath(joinpath(cfg.processed_dir, "BTCUSDT"))
        touch(joinpath(cfg.processed_dir, "BTCUSDT", "$day.csv"))
        @test MarketTickStreamer._processed_exists(cfg, "btcusdt", day)
        @test MarketTickStreamer._processed_exists(cfg, "BTCUSDT", day)
        @test !MarketTickStreamer._processed_exists(cfg, "ethusdt", day)
    end
end

@testset "start-up warning without an interactive thread: the cases" begin
    warn = MarketTickStreamer._warn_shared_thread
    sink = "an interrupt can end the sink task and lose the prints it has not written"
    page = "an interrupt taken while a page is requested can be lost"
    @test MarketTickStreamer.SINK_AT_RISK == sink
    @test MarketTickStreamer.PAGE_AT_RISK == page
    # Without an interactive thread and with one default thread, the message
    # names the risk; with more default threads the process itself is at risk.
    cases = (
        (
            sink,
            "no interactive thread: an interrupt can end the sink task and lose the " *
            "prints it has not written; start Julia with an interactive thread " *
            "(--threads=auto or --threads=N,1)",
            "no interactive thread: an interrupt can end the sink task and lose the " *
            "prints it has not written, and with more than one thread it can end the " *
            "Julia process; start Julia with an interactive thread " *
            "(--threads=auto or --threads=N,1)",
        ),
        (
            page,
            "no interactive thread: an interrupt taken while a page is requested can " *
            "be lost; start Julia with an interactive thread " *
            "(--threads=auto or --threads=N,1)",
            "no interactive thread: an interrupt taken while a page is requested can " *
            "be lost, and with more than one thread it can end the Julia process; " *
            "start Julia with an interactive thread (--threads=auto or --threads=N,1)",
        ),
    )
    for (risk, single, shared) in cases
        @test_logs (:warn, single) warn(risk; interactive = 0, default = 1)
        @test_logs (:warn, shared) warn(risk; interactive = 0, default = 2)
        @test_logs (:warn, shared) warn(risk; interactive = 0, default = 8)
        @test_logs warn(risk; interactive = 1, default = 1)
        @test_logs warn(risk; interactive = 1, default = 4)
        @test_logs warn(risk; interactive = 2, default = 4)
    end
    # With no risk of its own, one default thread is silent.
    process_only =
        "no interactive thread: with more than one thread an interrupt can end the " *
        "Julia process; start Julia with an interactive thread " *
        "(--threads=auto or --threads=N,1)"
    @test_logs warn(nothing; interactive = 0, default = 1)
    @test_logs warn(nothing; interactive = 1, default = 2)
    @test_logs (:warn, process_only) warn(nothing; interactive = 0, default = 2)
    @test_logs (:warn, process_only) warn(nothing; interactive = 0, default = 8)
    # The return value is `nothing` whether a record is logged or not.
    @test warn(nothing; interactive = 0, default = 1) === nothing
    @test (@test_logs (:warn,) match_mode = :any warn(
        "x";
        interactive = 0,
        default = 1,
    )) === nothing
    # The risk is a required positional argument.
    @test_throws MethodError warn()
    @test_throws MethodError warn(0)
end

@testset "start-up warning without an interactive thread: real thread layouts" begin
    child = joinpath(@__DIR__, "thread_layout_child.jl")
    process_only =
        "no interactive thread: with more than one thread an interrupt can end the " *
        "Julia process; start Julia with an interactive thread " *
        "(--threads=auto or --threads=N,1)"
    page_shared =
        "no interactive thread: an interrupt taken while a page is requested can be " *
        "lost, and with more than one thread it can end the Julia process; start " *
        "Julia with an interactive thread (--threads=auto or --threads=N,1)"
    page_single =
        "no interactive thread: an interrupt taken while a page is requested can be " *
        "lost; start Julia with an interactive thread (--threads=auto or --threads=N,1)"
    sink_shared =
        "no interactive thread: an interrupt can end the sink task and lose the " *
        "prints it has not written, and with more than one thread it can end the " *
        "Julia process; start Julia with an interactive thread " *
        "(--threads=auto or --threads=N,1)"
    sink_single =
        "no interactive thread: an interrupt can end the sink task and lose the " *
        "prints it has not written; start Julia with an interactive thread " *
        "(--threads=auto or --threads=N,1)"
    # What each call of the child is to say, by the marker it writes before it.
    expected = Dict(
        "2,0" => (
            "itch" => process_only,
            "iex" => process_only,
            "rest" => page_shared,
            "bulk" => process_only,
            "capture" => sink_shared,
        ),
        "1" => (
            "itch" => nothing,
            "iex" => nothing,
            "rest" => page_single,
            "bulk" => nothing,
            "capture" => sink_single,
        ),
    )
    mktempdir() do root
        rest_port = freeport(9871)
        closed_port = freeport(rest_port + 1)        # nothing listens on it
        server = start_mock_binance_rest(rest_port; trades_per_day = 7)
        try
            procs = Dict{String,Any}()
            paths = Dict{String,Any}()
            for layout in ("2,0", "1")
                dir = joinpath(root, "layout_" * replace(layout, "," => "_"))
                mkpath(dir)
                config_path = mock_binance_config_toml(
                    dir;
                    ws_port = 9999,
                    rest_port = rest_port,
                    start_date = string(MOCK_BINANCE_EPOCH),
                    end_date = string(MOCK_BINANCE_EPOCH),
                )
                # The same day from the vendor's dump: a bulk backfill is a
                # download and has no page to lose.
                bulk_dir = joinpath(dir, "bulk")
                mkpath(bulk_dir)
                bulk_config_path = mock_binance_config_toml(
                    bulk_dir;
                    ws_port = 9999,
                    rest_port = rest_port,
                    source = "bulk",
                    backfill_feed = "trade",
                    start_date = string(MOCK_BINANCE_EPOCH),
                    end_date = string(MOCK_BINANCE_EPOCH),
                )
                # A capture of a venue that does not answer: the stream's port is
                # the closed one, so the session ends once its one retry is spent.
                capture_dir = joinpath(dir, "capture")
                mkpath(capture_dir)
                capture_config_path = mock_binance_config_toml(
                    capture_dir;
                    ws_port = closed_port,
                    rest_port = rest_port,
                )
                out_path = joinpath(dir, "child.out")
                err_path = joinpath(dir, "child.err")
                cmd = `$(Base.julia_cmd()) --startup-file=no --threads=$layout
                       --project=$(Base.active_project()) $child $config_path $dir
                       $closed_port $bulk_config_path $capture_config_path`
                procs[layout] =
                    run(pipeline(cmd; stdout = out_path, stderr = err_path); wait = false)
                paths[layout] = (out_path, err_path)
            end
            for layout in ("2,0", "1")
                p = procs[layout]
                ended = timedwait(() -> process_exited(p), 300.0) === :ok
                ended || kill(p, Base.SIGKILL)
                @test ended
                @test success(p)
                out = read(paths[layout][1], String)
                err = read(paths[layout][2], String)
                @test count("FETCH threw", out) == 2
                @test occursin("BACKFILL 1", out)
                @test occursin("BULK 1", out)
                @test occursin("CAPTURE failed 0", out)
                @test !occursin("no interactive thread", out)
                # Each record belongs to the call that issued it: the counts
                # alone do not tell a REST backfill from a bulk one.
                for (name, message) in expected[layout]
                    said = match(Regex("^PHASE $name\\n(.*?)(?=^PHASE |\\z)", "ms"), err)
                    @test said !== nothing
                    said === nothing && continue
                    n = count("no interactive thread", said[1])
                    if message === nothing
                        @test n == 0
                    else
                        @test n == 1 && occursin(message, said[1])
                    end
                end
                # None outside the calls, before the first marker included.
                @test count("no interactive thread", err) ==
                      count(!isnothing ∘ last, expected[layout])
            end
        finally
            close(server)
        end
    end
end
