# Architecture

The package acquires tick-by-tick (trade-level) market data, live and
historical, for testing time series analysis methods on a real-time data
flux; configuration and entry points are on the [usage page](usage.md).

## 1. Data flow

```
                       ┌──────────────────────────────────────────────────────────────────┐
 config/config.toml ──▶│                        MarketTickStreamer                        │
 .env (credentials) ──▶│                                                                  │
                       │  AbstractProvider: the Alpaca and Binance adapters, by dispatch  │
                       │      ▼                                         ▼                 │
                       │  live_source                      historical_trades, bulk_trades │
                       │  WebSocket                        REST pages or daily dumps      │
                       │      │                            itch50_trades, iex_hist_trades │
                       │      ▼                            vendor day files               │
                       │  Channel{Trade}  bounded, typed                │                 │
                       │      │                                         │ pages           │
                       │      ▼                                         │                 │
                       │     tee ──────────▶ analysis taps              │                 │
                       │      │                                         │                 │
                       │      ▼                                         ▼                 │
                       │  run_sink!                               write_batch!            │
                       │      │                                         │                 │
                       │      └─────────────────▶ raw/ ◀────────────────┘                 │
                       │             NDJSON parts + <id>.meta.toml                        │
                       │                           │                                      │
                       │           ┌───────────────┼───────────────┐                      │
                       │           ▼               ▼               ▼                      │
                       │     replay_source    compact_raw    follow_source                │
                       │   ▶ Channel{Trade}        ▼        ▶ Channel{Trade} in           │
                       │                      processed/      another process             │
                       │                SYMBOL/DATE.csv|.arrow                            │
                       │                           │                                      │
                       │                           ▼                                      │
                       │        eachday, read_processed, replay_source                    │
                       └──────────────────────────────────────────────────────────────────┘
```

The central abstraction is `Channel{Trade}`: live, replay and follow produce
the same typed stream, so a real-time analysis consumer developed against
`replay_source` runs unchanged against the live feed or against a capture
running in another process. Backfill and import write through the same sink
as a capture, so everything downstream of the raw layer is one path. The
channels are bounded: a slow consumer blocks its producer, and nothing is
dropped or buffered without limit.

## 2. Canonical schema

`Trade(symbol, time_ns, recv_ns, price, size, exchange, conditions, tape, id)`
is an immutable struct with concrete field types, the same for every
provider.

- Timestamps are `Int64` nanoseconds since the UNIX epoch (UTC).
  `Dates.DateTime` has millisecond resolution and would truncate the
  nanosecond RFC 3339 timestamps Alpaca sends, so the package parses them
  itself (`rfc3339_to_ns`), exactly at every fractional width. The integers
  map directly onto Arrow `Timestamp(ns)`.
- Each tick carries two clocks, `time_ns` (exchange event time) and
  `recv_ns` (local receipt), whose difference measures pipeline latency.
  `recv_ns = 0` marks backfilled rows. Replay paces on receipt time when
  every record has one and on exchange time otherwise, unless `clock`
  selects either.
- The venue's own resolution is recorded: the SIP delivers nanoseconds;
  Binance delivers milliseconds unless asked for microseconds, which the
  adapter asks for. Every session sidecar carries
  `provenance.timestamp_unit`.

## 3. Persistence: two layers

1. Raw: append-only NDJSON, one `Trade` per line, session-stamped filenames
   with size-based part rolling, never reopened or overwritten. Chosen over
   binary formats because it tolerates a crash (a torn final line loses one
   tick, and `read_raw` skips it with a warning) and can be inspected by
   eye. Writes are batched (`flush_max_ticks` / `flush_interval_s`) to keep
   I/O off the hot path.
2. Processed: per-symbol, per-trading-day (the provider's calendar: New York
   for Alpaca, UTC for Binance) CSV or Arrow, time-sorted, produced by
   `compact_raw`. CSV is the default and `storage.processed_format` selects
   Arrow for larger volumes. A rewrite never destroys a result: the new file
   takes the canonical name and the file it displaces is kept as a numbered
   backup, `_#1`, `_#2`, …, so the canonical path is always the newest data;
   a rewrite with the same bytes leaves the file as it was. These are the
   semantics of DrWatson's `safesave`, implemented here because DrWatson
   would bring JLD2 and FileIO's loader stack into a library whose processed
   formats are CSV and Arrow. The write goes to a temporary file of its own
   first and is renamed into place, so neither a reader nor a second writer
   of the same day sees a half-written file.

The processed layer is read back through three functions. `corpus_inventory`
lists what the tree holds per symbol from file metadata alone; `eachday`
iterates a selection one trading day at a time, the symbols of a day merged
on exchange time, with an exchange-local time-of-day window and the
price-forming population as options; `read_processed` materializes a
selection and refuses one that would exceed `limits.read_mem_fraction` of
the free memory. Every day is loaded in full before its filters apply, so
the memory bound is the busiest selected date, as for replay.

A venue's daily bulk files are a third input to the raw layer. With
`backfill.source = "bulk"` the backfill fetches Binance's dump of each day,
verifies the venue's checksum, keeps the file under `data/bulk/` as the
vendor's record, and streams its rows through the same per-day raw sink and
compaction as a REST page walk, so the raw layer remains the one source of
truth every reader understands, at the cost of disk space.

If the raw layer has to scale, it can move to `Arrow.append` on
stream-format files queried with DuckDB.jl; the `Trade`-channel interface
confines that change to `sinks.jl`.

## 4. Concurrency model

Plain Julia tasks; the one lock orders a stop against the registration of a
new connection. The producer (WebSocket read loop) `put!`s into the bounded
channel; the sink task drains it with a poll/batch loop
(0.05 s idle poll, negligible against a 30 s flush interval). Closing the
channel is the only shutdown signal: producer exit (deadline, fatal error,
retry exhaustion, `stop!`) closes it, the sink drains what remains, flushes,
and returns its count. Ctrl-C is converted to `InterruptException`
(`Base.exit_on_sigint(false)`) and takes the same path, so an interrupt
loses no data.

A capture ends by stopping the producer, waiting for the sink and closing the
part, and only then is its sidecar finalized. These steps run to their end: a
further interrupt while they run is recorded and does not shorten them, so a
second Ctrl-C costs no print and no part grows after its sidecar has left
`running`. The wait is bounded at 5 s for a producer that does not end, plus
the writes of what the sink still holds then: the prints of the batch it is
collecting or writing, at most `flush_max_ticks`, and those left in the
channel, at most `channel_capacity`, written in batches of up to
`flush_max_ticks`. A
write has no bound of its own: where one never returns (a file system that has stopped answering),
Ctrl-C does not end the process and SIGTERM does, which leaves the sidecar
`running` for the next session to reconcile as `aborted`.

Julia throws the interrupt in the task its first thread is running or, while
that thread is idle, in the task that last waited on it. With an interactive
thread, which is Julia's default and what `--threads=auto` gives, that is the
main task, where the scripts call `run_stream`, and the above holds: no
other task a capture starts waits on that thread. The session lock's refresh
timer is kept off it by construction. Pidfile pins the timer's task to the
thread of the task that takes the lock when that task is pinned itself, as
the main task is, so the lock is taken from a task of the default pool;
taken from the main task, the timer would wait on the first thread from its
first refresh on, a minute into the session, and take every interrupt meant for
the session. Every request to a venue or an archive host runs in the default
pool for the same reason: the market-clock call before a capture, the pages of
a backfill, the size and checksum lookups of the vendor fetchers and their
downloads. HTTP.jl runs a request in tasks of the pool of the task that sends
it, and on the first thread the one reading the response takes an interrupt
meant for the caller. While the response has yet to begin, it passes the
interrupt on at once; through 2.4.4 not always under `--threads=N,0`, as told
below. Taken while the body of a request read whole arrives (the clock call, a
backfill page), the interrupt is lost: the request runs on to its
read timeout and is retried, and a retry that succeeds lets the call return as
if Ctrl-C had not been pressed. Taken while the body of a download arrives, it
ends the download at once. With the requests in the default pool,
Ctrl-C reaches a capture's start, a backfill or a fetch at once, and the
request it leaves behind ends on its own: that of a download as told next, any
other with its response, or when HTTP.jl's timeout fires and closes the
connection. A stopped
download begins no further try, and an attempt
or a connection waiting out a retry's backoff ends within about a tenth of a
second. Its request in flight writes nothing more to the partial file and
closes its connection at its next read of the response, on one connection as
on several; a pause the rate cap imposes ends with the stop, within about a
tenth of a second. A request whose host has gone silent ends at its read
timeout. The stop
waits for a write in progress, through further interrupts, so that nothing
reaches the partial file once the call has ended; as for a capture, where that
write never returns Ctrl-C does not end the call and SIGTERM does. A capture
started in a task of its own
(`Threads.@spawn run_stream(cfg)`) is not the one Ctrl-C reaches. Started with
`--threads=1` or `--threads=N,0`, the session's tasks share the first thread,
and where the interrupt lands decides what it does:

- in the producer, it ends the session as cleanly;
- in the sink task, it ends the session with the prints the sink had not yet
  written lost: those of the batch it was collecting or writing and those
  still in the channel. The sidecar's `ticks` then counts the batches the
  sink completed, and the part can hold lines of the batch it was writing as
  well. The log says so;
- in a guard task (the session deadline, the stop at the close, the 5 s bound
  on the shutdown), it ends that guard alone and the session runs on without
  it;
- in one of HTTP.jl's tasks for a request, it may never reach the caller.
  Taken by the task reading the body of a request read whole (the clock call,
  a backfill page), it is lost: the request runs on to its read timeout and is
  retried, and when the retry succeeds the call goes on as if Ctrl-C had not
  been pressed. Taken while the body of a download arrives, it ends the
  download at once. Through 2.4.4, under `--threads=N,0`, a request read
  whole lost it before the response had begun as well: in 8 of 10 trials
  under `--threads=2,0` on Julia 1.13.5, where the request ran through its
  read timeout and its retry. The caller now waits anew every few
  milliseconds and took the interrupt in 10 of 10;
- in the session lock's refresh timer, it ends the refresh: the session runs
  on, and ten minutes after the last refresh another starter can break the
  lock. The caller of a download, of a request and of a backfill's pauses
  waits anew every few milliseconds (it asks Julia's timer for 10 ms at most
  between two looks and for 0.1 s at most in a pause), and the timer is then
  the task that last waited only in the instant after a refresh, one a
  minute. A capture waits as before. Through 2.4.4 such a caller waited once,
  and the timer took the interrupt whenever it arrived after the lock's first
  refresh, a minute into the session, while the other tasks of the session
  waited on a host gone silent: in 14 of 14 trials under `--threads=1` and in
  6 of 6 under `--threads=2,0` on Julia 1.13.5, where a second Ctrl-C then
  ended the call. With the caller waiting anew, the first Ctrl-C ended the
  call in 8 of 8 and in 6 of 6 trials under the same conditions, and the
  timer went on refreshing.

With `--threads=N,0` and N ≥ 2, Ctrl-C can also end the Julia process. Two
ends were seen, both in a task that is finishing: `fatal: error thrown and no
exception handler available`, which nothing can catch there, carrying the
interrupt itself, "attempt to switch to exited task" or "unlock count must
match lock count"
([JuliaLang/julia#56462](https://github.com/JuliaLang/julia/issues/56462)
reports this one); and an abort (signal 6) in `jl_finish_task`. Nothing of
the call runs to its end then: a capture loses what its sink and channel held
and leaves the sidecar `running`, which the next session reconciles as
`aborted`, and a download leaves its partial file as far as it was written.
How often it happens depends on the Julia version, on the number of threads
and on what the tasks do. A program of a few lines whose tasks wake each
other through a condition was ended by one interrupt in 17, 12 and 11 of 20
trials on Julia 1.13.4 with two, three and four threads, in 17 of 20 on
1.14.0-beta2 with two, and in none of 20 on 1.12.7 with two. A
`Threads.@threads` loop whose iterations sleep was ended in 20 of 20 trials
on 1.12.7 with eight threads, in 1 of 20 with two, and in 10 of 20 on 1.13.4
with eight. No thread was interactive in these trials, and neither program
was ended in any trial with an interactive thread or under `--threads=1`. A
download on four connections under `--threads=2,0`, on Julia 1.13.4, was
aborted in 2 of 110 runs with version 2.4.2 and in none of 122 with 2.4.3,
which does not show the case to be gone. Do not start a capture, a backfill
or a fetch with `--threads=N,0`. The environment variable
`JULIA_NUM_THREADS` set to `N,0` gives the same layout, and set to `1` or to
the empty string that of `--threads=1`.

A capture or a backfill over REST started without an interactive thread warns
at its start of the costliest case: the sink task for a capture, a page's
request for a backfill. A bulk backfill and the day-file fetchers
(`fetch_itch50`, `fetch_iex_hist`) warn under `--threads=N,0` and say nothing
under `--threads=1`, where the interrupt ends a download whichever of the
download's own tasks takes it. No warning names the cases that remain: the
guard tasks of a capture, the session lock's refresh timer in the instant
after a refresh, and a request read whole outside a backfill's pages (the
clock call before a capture, IEX's index before a fetch).

## 5. Failure handling

- **Reconnection**: jittered exponential backoff
  (`base·2^attempt`, capped), attempt counter reset after any connection
  that delivered prints, or that opened and stayed open for
  `stream.stale_timeout_s`, so a quiet symbol cut by the watchdog does not
  use up the attempts while an endpoint that never opens a connection still
  does;
  bounded by `reconnect_max_retries`.
- **Session deadline**: `limits.max_session_hours` is enforced by a guard
  task, so it also ends a connection that never drops; the reconnect loop
  alone would only test it between connections.
- **Fatal and retryable errors**: Alpaca error codes 401–406 and 409–411
  (bad auth, connection limit, bad subscription) abort immediately, since
  retrying them risks a ban. The exception is a connection limit (406) met
  after an earlier connection of the session opened: the server most likely
  still counts that connection, which the watchdog cut, so it is retried.
  Both adapters return the fatal signal from their frame handler, and
  `stream_websocket!` throws it after the connection returns, since an
  exception thrown inside the handler arrives wrapped and would be retried
  as a disconnect.
- **Stale connections**: HTTP.jl 1.x websockets have no read-idle timeout, so
  a watchdog task force-closes the socket after `stream.stale_timeout_s`
  without a frame, triggering the normal reconnect path. The answer to the
  upgrade request has the same bound: a server that accepts the TCP
  connection and never answers costs one attempt, not the session.
- **Market-hours guards**: `/v2/clock` gates connection
  (`stream.require_market_open`); `stream.wait_for_open` sleeps until the
  next open instead of exiting, before the session takes the data tree's
  lock; `stream.stop_at_market_close` schedules a
  stop at `next_close` so an unattended session does not idle on a dead
  overnight connection. Half-days and holidays need no special case: the
  schedule is read from the clock endpoint and no local calendar is kept.
  Delayed feeds (`delayed_sip`, 15 min) shift both guards by the feed
  delay via `feed_delay_ns`: the open-wait extends past the silent
  post-open window and the close guard runs to `next_close + delay + 65 s`
  (`next_close + 5 s` on a real-time feed) so the delayed tail of the tape
  is captured.
- **Shutdown**: `stop!` and the watchdog sever the transport instead of
  performing the CLOSE handshake: the handshake reads until the peer
  answers, which a silent peer never does, and from another task than the
  protocol loop's it would read the socket concurrently with it. The read
  loop meets the end of the stream and returns. Every other end of a
  connection sends a CLOSE and waits two seconds for the answer before
  severing. The connection is registered with the session as soon as the
  upgrade request is sent, so a stop also reaches one the server has not
  answered. Before that, while TCP and TLS are set up (HTTP.jl's
  `connect_timeout`, 30 s), there is no socket to sever; five seconds after
  `stop!` the tick channel is closed regardless, so the sinks finish and the
  session ends. A session ends `failed` when no upgrade of it was accepted and
  no print arrived, a stop during the first upgrade included.
- **Resource guards**: free-disk check before and during a session
  (`limits.min_free_disk_gb`; a breach mid-session stops the stream through
  `stop!`); compaction reroutes raw inputs whose estimated footprint
  exceeds `limits.compact_mem_fraction` of free RAM through bounded-memory
  spill compaction, which keeps at most `limits.max_open_spill_files` spill
  files open and so stays inside the file-descriptor limit however many
  symbol-days the input spans; a channel-occupancy warning fires when the
  sink lags the stream (>80% capacity).
- **Writes the disk cannot take**: a raw part, the scratch copy of a spill
  compaction, a day file, a sidecar and a marker are written through one
  checked writer (`src/diskio.jl`), as a vendor download is. Julia's
  `IOStream` returns a short count without an error for a block above its
  32 KiB buffer that the file cannot take, and drops a smaller one when the
  flush that writes it fails, so a writer that does not look loses bytes
  silently. Here such a write throws `ResourceError`. A day file and a sidecar
  go to a temporary name and are renamed, so each is whole or as it was; a
  raw part holds the lines that fit, the last of them possibly cut, and the
  failure ends its session.
- **REST requests**: every request carries a read and a
  connection timeout (`[rest]`), so a server that accepts a connection and
  goes silent cannot block a backfill for good. Timeouts, refused or dropped
  connections and 429/5xx are retried with exponential backoff, honoring
  `Retry-After` up to ten minutes; anything else fails at once.
- **Session state**: none of it is process-global. A session runs under its
  own logger (`with_logger`), which it closes when it ends, and its stop
  flag is an atomic owned by the session and shared with that logger to mute
  transport teardown noise. The caller's global logger is untouched, and two
  sessions in one process neither share a log nor mute each other.
- **Analysis taps**: `tee` drops an output its consumer closed, with a
  warning, and keeps feeding the others, so a dead tap does not end
  persistence. The fan-out task is monitored, and its own failure is logged.
- **Data integrity**: compaction removes exact duplicate prints
  (reconnection double-delivery, overlapping backfill/live captures);
  `session_report` audits every capture for duplicates, exchange-time gaps,
  out-of-order delivery, and clock skew (negative receive latency) before
  the data is analyzed.
- **Provenance**: every session (stream, backfill, import) writes its
  `<session_id>.meta.toml` sidecar at start (`status = "running"`; git
  commit and dirty flag, versions, hostname, pid, the hardware fingerprint
  of CPU model and cores, memory, thread and BLAS-thread counts and
  `versioninfo`, and the full config snapshot) and finalizes it at
  exit (`completed` / `interrupted` / `failed`, counts: prints received, and
  for a backfill or an import the prints stored after compaction removed
  duplicates). A copy of the resolved `Manifest.toml` is written beside it
  as `<session>.manifest.toml` and named under `provenance.manifest`: no
  manifest is tracked in the repository, so this copy is what pins the
  dependency versions a session ran with. Startup reconciliation relabels
  sidecars of dead processes `aborted` and reports zero-byte raw stubs, so
  provenance survives SIGKILL, which a shutdown handler alone could not
  guarantee (Ctrl-C delivery to a threaded Julia process is best-effort).
- **Reproducible randomness**: the package's only random draws are the
  jitter of its backoff schedules, REST retries and stream reconnects. Both
  generators derive from one seed, `[rng] seed`, drawn from the OS at load
  when the configuration names none and recorded in the sidecar's config
  snapshot, so a session's retry and reconnect schedule can be replayed
  from its sidecar.
- **Backfill**: per-(symbol, trading-day) download loop with page-streamed
  sink writes, so memory is bounded by one REST page plus the configured
  heap ceiling (`limits.max_live_heap_mb`: a full GC, then a stop with a
  `ResourceError`); `backfill.resume` skips pairs already processed, so a
  rerun after any abort resumes. Compaction spills to per-group files when
  the input exceeds the in-memory budget, bounding memory by the largest
  single (symbol, day) group. Those files go beside `out_dir`, never to
  `tempdir()`:
  the spill copies the whole input once, and where `/tmp` is a tmpfs, the
  default on several systemd distributions, it is RAM, so the bounded-memory
  path would otherwise be the one that exhausts memory. The free space is
  checked before the first line is read.
- **Single-instance lock**: a PID-file lock per data tree prevents two
  sessions from interleaving on one raw directory; the holder refreshes it
  every minute, and a lock whose process is gone is broken after two.

## 6. Dependency decisions

| Choice | Rationale |
|---|---|
| `HTTP.jl` pinned to 1.x | 2.x is a rewrite on a new transport (Reseau.jl backend). The stale-connection watchdog exists because 1.x WebSockets have no read-idle timeout, and the chunked downloads because 1.x bounds a whole request by one timeout; both go with the migration, which otherwise renames keyword arguments (`readtimeout`→`read_idle_timeout` etc.). |
| `JSON.jl` 1.x (since 0.3.0; JSON3 before) | JSON3 is deprecated in General and caps Parsers at 2, which blocks CSV 1.x. Measured with JSON.jl 1.10 against JSON3, on one core: a raw line parses straight into `Trade` four times faster, with no `SubString` penalty, and a 10 000-trade REST page about 80 times faster, the JSON3 cost being quadratic in page length. |
| No `WebSockets.jl` | Abandoned (last release 2022). `HTTP.WebSockets` is the ecosystem standard. |
| No `AlpacaMarkets.jl` | REST-only, single maintainer, pins that conflict with a modern stack. The direct HTTP and JSON code is a few hundred lines. |
| `PrecompileTools.jl` | The consumer-facing paths are compiled with the package; the first `compact_raw` and the first processed-file replay cost seconds of compilation before. |
| `DotEnv.jl` 1.0 (`load!`) | Registered and stable, with a narrow scope. |
| Custom ns timestamps over `NanoDates.jl` | One regex and integer arithmetic, with no dependency on the hot path; NanoDates remains an option as a display layer. |
| Hand-rolled backoff | `Base.retry`/Retry.jl do not fit a stateful reconnect loop with attempt-reset semantics. |
| Plotting as package extensions | CairoMakie and UnicodePlots are weak dependencies. A consumer that feeds an estimator from `Channel{Trade}` should not install or precompile a plotting stack to do it; the figures load with `using CairoMakie`, the monitor's plots with `using UnicodePlots`. |
| No `MathTeXEngine.jl` dependency | The Computer Modern faces come from Makie's `theme_latexfonts()`, which wraps the same fonts. |

## 7. Testing strategy

`test/mock_alpaca.jl` implements the Alpaca REST + WebSocket v2 protocol
in-process (scriptable per-connection behavior: batches, then fatal codes),
and `test/mock_binance.jl` the Binance REST and WebSocket APIs and the
daily bulk files with their checksums, so the full pipeline (connect, auth,
subscribe, stream, reconnect, fatal stop, batched persistence, backfill,
compaction, replay) runs end-to-end on both venues with no credentials and
no network. The vendor readers and the import run on
synthetic ITCH 5.0 and IEX HIST files built by the suite, and the resumable
downloader against a mock file host. Unit tests cover timestamp round-trips
at every fractional width, offset normalization, config validation, sink
rolling/never-reopen, corrupt-line recovery, safesave compaction, `tee`
fan-out, replay pacing, and following a running session through torn lines,
rolls and the sidecar's end. The three worked examples under `examples/`
are executed, and static QA runs with the suite: Aqua, JET, ExplicitImports
and AllocCheck.

## 8. Visualization

The figures are implemented in `ext/MarketTickStreamerMakieExt.jl`, a package
extension triggered by CairoMakie; the package declares and documents the
functions (`src/figures.jl`) and keeps the plotting-free numerics
(`src/diagnostics.jl`): survival functions, tail-preserving thinning, min–max
decimation, the Hill estimator.

Two figure families with identical styling (Computer Modern, boxed axes,
no titles, `HH:MM` exchange-time axes, log ticks at powers of ten with
2×/5× intermediates and `10⁰ → 1`, `10¹ → 10` collapse, in-axis count and fitted
tail-exponent annotations):

- **Session figures**: one 2×2 panel per (symbol, trading day) from raw
  captures: price path (min–max decimated), trades per minute, and
  survival functions (CCDFs) of inter-arrival times and trade sizes on
  log-log axes: the distributions whose heavy tails matter most to the
  methods the package serves, and which linear histograms hide.
- **Overview figures**: one panel per symbol across many days from the
  processed tree: price on a concatenated *trading-time* axis (overnight
  gaps removed, session boundaries marked), a day × session-minute
  activity heatmap, and pooled intra-session waiting-time and size CCDFs;
  overnight gaps are excluded by construction because they would
  contaminate the waiting-time tail.

CCDF point clouds are deterministically thinned (tail-preserving) and
price paths min–max decimated, so vector exports of million-tick figures
stay small. PDF + PNG (`px_per_unit = 4`) via `scripts/visualize.jl`
(raw-file mode prints the `session_report` QA table; `--overview` sweeps the
processed tree with symbol/date filters).

## 9. Live monitoring

`monitor.jl` implements attach-mode monitoring: a separate read-only
process tails the session's raw NDJSON part files (incremental offsets,
torn-line carries, roll-aware) and renders an in-terminal dashboard: tick
totals and rate, tape-head timestamp and lag, per-symbol counts. The
dashboard is text; with UnicodePlots loaded a second package extension adds
a rate-history plot and draws the counts as a bar chart (headless-safe).
An attached process was chosen over an in-process panel because it cannot
interfere with the capture or its logging, and it attaches to a live capture
or a backfill at any point, including one started by another process.
Refresh cadence and panel sizing come from the `[monitor]` config table;
`scripts/monitor.jl` is the entry point.

