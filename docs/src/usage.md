# Usage and configuration

Everything tunable lives in `config/config.toml`. The parser enforces what
the comments state (types, enumerated choices, bounds) and fails with a
message naming the offending key, so a session cannot start from a
configuration it could not honor.

## Credentials

Keys come from the file named by `credentials.env_file` (`.env` at the
repository root in the shipped configuration) or from the process environment,
never from the configuration file itself. Copy the template and fill it in:

```bash
cp .env.example .env      # then set ALPACA_API_KEY_ID and ALPACA_SECRET_KEY
chmod 600 .env
```

Paper-account keys work for market data; point `[alpaca] trading_base` at
the paper endpoint, as the shipped configuration does.
[`load_credentials!`](@ref) warns if the file is group- or world-readable.

## Entry points

Every script activates and instantiates the scripts environment itself
(`scripts/Project.toml`: the package by path, plus CairoMakie and UnicodePlots
for the figures and the dashboard plots), so a fresh clone needs no
preparation. Each reads `config/config.toml` unless given another
configuration with `--config <path>` (or `--config=<path>`); `stream.jl` and
`backfill.jl` also take the path as their only argument.

```bash
julia --threads=auto scripts/stream.jl   # live capture
julia scripts/backfill.jl                # historical download over the configured window
julia scripts/import.jl itch50 data/bulk/itch50/12302019.NASDAQ_ITCH50.gz --symbols=AAPL,MSFT   # a vendor day file → processed/
julia scripts/compact.jl  data/raw/<session>_part001.jsonl
julia scripts/replay.jl   data/raw/<session>_part001.jsonl
julia scripts/visualize.jl data/raw/<session>_part001.jsonl
julia scripts/monitor.jl                 # read-only dashboard for a running session
```

From the REPL the same operations are [`run_stream`](@ref),
[`run_backfill`](@ref), [`run_import`](@ref), [`compact_raw`](@ref) and
[`replay_source`](@ref).
The figure functions need `using CairoMakie` beside the package, and
[`monitor_raw`](@ref) draws its plots once `using UnicodePlots` has run; the
package itself depends on neither.

## `[provider]`

| Key | Meaning |
| --- | --- |
| `name` | Provider adapter. One of: `"alpaca"` (US equities, credentialed), `"binance"` (crypto spot, public), or the name of an adapter registered by another package (see the providers page of the API reference). |
| `feed` | Live feed. Binance: `"trade"` or `"aggTrade"`. Alpaca: one of `"iex"` (real-time, single venue, 30 symbols on the free tier), `"delayed_sip"` (consolidated tape, 15 minutes late, free), `"sip"` (real-time consolidated, paid). |

On the free tier `delayed_sip` is the better choice for research: it carries
the consolidated tape, where `iex` carries one venue, and a fixed 15-minute
offset does not matter to an analysis that does not trade on it.

## `[credentials]`

| Key | Meaning |
| --- | --- |
| `env_file` | `KEY=value` file holding the API credentials, relative to the configuration file unless absolute. |

Relative paths are resolved against the directory of the configuration file,
so a configuration can be copied into any project and keeps working.
`load_config()` without an argument reads the repository's own
`config/config.toml`, and is refused in an installed copy of the package,
where that file is a read-only template to copy
(`MarketTickStreamer.DEFAULT_CONFIG`).

## `[stream]`

| Key | Meaning |
| --- | --- |
| `symbols` | Subscription list, from one to `limits.max_symbols` entries. |
| `channels` | Subset of `"trades"`, `"quotes"`, `"bars"`. Trades only by default: quote and bar frames are parsed into [`Quote`](@ref) and [`Bar`](@ref) and delivered to the `on_quote` / `on_bar` callbacks of [`live_source`](@ref), but neither is persisted. A quote stream carries an order of magnitude more messages than the trade stream, and persisting it is out of scope until a microstructure question requires it. |
| `require_market_open` | Query the market clock before connecting and exit if closed. |
| `wait_for_open` | When closed, sleep until the next open instead of exiting. The wait is shifted by the feed's intrinsic delay, and the session takes the data tree's lock only when it ends. |
| `stop_at_market_close` | Schedule a stop at the session's next close, likewise shifted. |
| `reconnect_max_retries` | Reconnection attempts per disconnect before giving up. The counter resets after any connection that delivered prints, or that opened and stayed open for `stale_timeout_s`. |
| `reconnect_base_delay_s` | Backoff base; the delay is `base * 2^attempt`, jittered. |
| `reconnect_max_delay_s` | Backoff cap. |
| `stale_timeout_s` | Watchdog interval, at most a day: a connection that delivers no frame for this long is severed and retried, and so is an upgrade request the server leaves unanswered for this long. |

The watchdog exists because HTTP.jl 1.x WebSockets have no read idle
timeout, so a silently dead TCP connection would otherwise block the read
loop indefinitely.

## `[storage]`

| Key | Meaning |
| --- | --- |
| `data_dir` | Root of the data tree, relative to the configuration file, or absolute. |
| `raw_subdir` | Append-only NDJSON session files. |
| `processed_subdir` | Compacted per-symbol per-day files. |
| `bulk_subdir` | Vendor bulk files (`backfill.source = "bulk"`), kept as downloaded with their checksums, under `binance/SYMBOL/`. |
| `flush_interval_s` | Sink flush interval. |
| `flush_max_ticks` | Sink flush batch-size threshold; whichever trigger comes first. |
| `processed_format` | `"csv"` or `"arrow"`. CSV for interoperability and inspection; Arrow when size or read time demands it. |
| `processed_compression` | Compression of Arrow record batches: `"none"`, `"zstd"` or `"lz4"`; Arrow only. Uncompressed files are memory-mapped and read lazily. `"zstd"` is about five times smaller (8 against 44 bytes per print on a liquid US equity day) and is decompressed on load. |

## `[limits]`

The pipeline's safety margins.

| Key | Meaning |
| --- | --- |
| `max_session_hours` | Hard stop for a live session. |
| `max_raw_file_mb` | Roll to a new raw part file beyond this size. |
| `channel_capacity` | In-flight tick buffer; the producer blocks when full. |
| `max_symbols` | Subscription cap. |
| `min_free_disk_gb` | Refuse to start, and stop an active session, below this free space. |
| `max_live_heap_mb` | Live-heap ceiling, checked between backfill pages and between spill-compaction groups; past it a full GC runs, and if the heap is still above it the run stops with a `ResourceError`. In-memory compaction is bounded by `compact_mem_fraction` instead. |
| `max_open_spill_files` | File handles a spilling compaction keeps open at once. Each holds up to 64 KiB of lines not yet written. |
| `compact_mem_fraction` | Share of the free RAM an in-memory compaction may claim; beyond it the run spills. |
| `spill_headroom` | Scratch space a spilling compaction requires, as a multiple of the input size. |
| `compact_footprint_factor` | Estimated in-memory footprint per byte of input, which decides whether a file fits in memory. Only its ratio to `compact_mem_fraction` enters the decision. |
| `read_mem_fraction` | Share of the free RAM a materialized corpus read (`read_processed`) may claim; beyond it the read refuses and points at `eachday`. |

## `[replay]`

| Key | Meaning |
| --- | --- |
| `pace` | `"recorded"` honors the original inter-arrival times; `"max"` emits as fast as the consumer takes them. |
| `speed` | Time-compression factor when pacing is honored; `60.0` replays an hour in a minute. |
| `max_gap_s` | Longest gap replayed, in recorded seconds before `speed` applies; a longer gap (an overnight closure, a weekend) is shortened to it. `inf` (default) replays every gap. |
| `clock` | Timestamp that orders and paces the replay: `"recv"` (local receipt), `"exchange"` (the venue's own), or `"auto"`: receipt time when every record has it, exchange time otherwise. A backfilled recording has no receipt clock. |

## `[backfill]`

| Key | Meaning |
| --- | --- |
| `start_date`, `end_date` | Inclusive exchange dates on the provider's calendar (America/New_York for Alpaca, UTC for Binance). Either an ISO date `"YYYY-MM-DD"` or a sentinel: `"today"`, or `"today-<N>d"` for N calendar days back. Both must lie in 1678-01-01 to 2261-12-31, the whole years inside the span of an `Int64` nanosecond timestamp. |
| `feed` | Historical feed. Alpaca: `"iex"` or `"sip"`; free accounts have full SIP history back to 2016, minus the most recent 15 minutes. Binance: `"aggTrade"` by REST; `"aggTrade"` or `"trade"` from the daily bulk files. |
| `source` | `"rest"` walks the provider's historical endpoint page by page; `"bulk"` (Binance only) downloads the venue's daily file for each day, verifies its checksum and keeps it. Everything after that is the same run: raw parts per day, compaction, resume. |
| `page_limit` | Rows per REST page, from 1 to the provider maximum (Alpaca 10000, Binance 1000), which is also the default. A larger value is rejected: Binance clamps it without an error, and a clamped page reads as the end of the tape. |
| `rate_limit_sleep_s` | Pause between pages. The free tier allows 200 requests per minute. |
| `resume` | Skip `(symbol, day)` pairs already present under `processed/`, so an aborted download resumes instead of restarting. |
| `keep_raw` | Keep each day's raw NDJSON after it is compacted (default `true`). `false` is accepted only with `source = "bulk"`: the checksum-verified vendor file stays under `bulk/` as the day's record, its NDJSON copy (about 21 times its size on Binance `trades`) is deleted once the day is under `processed/`, and a rerun with `resume = false` rebuilds the day from the kept file without the network. The raw-layer tools (`session_report`, `coverage_report`, `monitor_raw`) then have nothing to read for that session; query the processed tree instead. |

The sentinels keep a committed configuration from going stale. They count
calendar days, not trading days: a window may land on a weekend or a holiday
and return nothing, which the session report will show as an empty capture
rather than an error.

## `[rest]`

| Key | Meaning |
| --- | --- |
| `request_timeout_s` | Read timeout of a REST request. Vendor files (Binance dumps, ITCH and IEX day files) are fetched in 8 MiB Range requests, each allowed this long or the time 50 kB/s would need, whichever is longer. |
| `connect_timeout_s` | Connection timeout of a REST request. |
| `max_retries` | Retries on transient failures: 429, 5xx, timeouts and dropped connections. |
| `max_download_mb_s` | Cap on the download rate of vendor files, in MB/s (10⁶ bytes per second); `0` leaves it uncapped. Each Range request is paced from its own start, so a stall earns no burst afterwards. Set it when a multi-gigabyte download shares a link with other traffic. With several connections the cap applies to their sum. |
| `download_connections` | Range requests a vendor file is fetched on at once, 1 to 8 (default 1). Over a long path with packet loss each TCP connection is limited on its own: across a 150 ms path, Nasdaq's ITCH host gave 0.6–0.75 MB/s on one connection and 1.6–2.1 MB/s on four, so a 12 GB day file takes about 2 h instead of 5. Chunks are appended in order, so an interrupted transfer resumes as a sequential one; up to three chunks per connection are held in memory. |

## `[rng]`

| Key | Meaning |
| --- | --- |
| `seed` | Master seed of the backoff jitter of REST retries and stream reconnects, a non-negative integer. Omitted, as in the shipped configuration, it is drawn from the OS at load. Either way the sidecar's config snapshot records it as `rng_seed`. |

## `[quality]`

`non_price_conditions` lists, per tape, the sale-condition codes that
disqualify a print from a price path. Tapes `"A"` and `"B"` are
CTA-processed, `"C"` is UTP-processed, `"O"` is the OTC tape; the same
character means different things across them, which is why the lists are
separate. The shipped defaults are derived from the tape plans'
sale-condition matrices. A table given here replaces the defaults as a
whole: a tape it leaves out has no list, and every print on that tape is
then kept, so a change to one tape copies the others from the defaults.

This is used only by [`price_forming`](@ref), [`filter_price_forming`](@ref)
and the `n_price_forming` column of [`session_report`](@ref). Capture is
never filtered; [Replay & Analysis Interfaces](replay.md) explains why the
distinction belongs to the analysis rather than to the recording.

A print carrying several conditions is disqualified by any one of them, and a
print on a tape with no list is kept. The set lands in the session sidecar
with the rest of the configuration, so a result stays attributable to the
eligibility rule that produced it.

To decode the codes themselves, fetch the provider's own glossary with
[`condition_map`](@ref) rather than assuming a mapping.

## `[monitor]`

Attach-mode terminal dashboard, read-only and opt-in.

| Key | Meaning |
| --- | --- |
| `refresh_s` | Refresh interval. |
| `top_symbols` | Rows in the per-symbol bar plot. |
| `rate_window_s` | Rate-history window; at least `refresh_s`. |

## `[logging]`

| Key | Meaning |
| --- | --- |
| `level` | `"debug"`, `"info"`, `"warn"` or `"error"`. |
| `log_to_file` | Tee the log to a per-session file under `log_dir`. |
| `log_dir` | Log directory, relative to the configuration file, or absolute. |

File logs are always flushed and are sanitized of terminal control
sequences, so a killed session still leaves a readable tail.

## `[alpaca]`

Endpoint roots, overridable so the suite can point the whole pipeline at an
in-process mock server. A key not listed here is rejected, in this table as
in every other.

| Key | Default |
| --- | --- |
| `trading_base` | `https://paper-api.alpaca.markets` (paper keys) or `https://api.alpaca.markets` (live keys). |
| `data_base` | `https://data.alpaca.markets` |
| `ws_base` | `wss://stream.data.alpaca.markets/v2` |

## `[binance]`

Endpoint roots, overridable in the same way.

| Key | Default |
| --- | --- |
| `rest_base` | `https://api.binance.com` |
| `ws_base` | `wss://stream.binance.com:9443` |
| `bulk_base` | `https://data.binance.vision`, the daily bulk files. |

The adapter requests microsecond timestamps, the clock of the bulk files,
through the REST header `X-MBX-TIME-UNIT` and the stream parameter `timeUnit`;
rows and frames in milliseconds are read as well. Every session sidecar
records `provenance.timestamp_unit`. A Binance capture whose sidecar lacks
the key was recorded in milliseconds.

## Importing vendor day files

Two archives publish one file per trading day holding every symbol, and
[`run_import`](@ref) reads them into the processed tree through the same
raw sink, compaction and sidecar as a backfill, so an imported day is
queried, replayed and resampled like a captured one.

**Nasdaq TotalView-ITCH 5.0** (`format = :itch50`): the full-day binary
files of `emi.nasdaq.com/ITCH/`, 3.5–18 GB gzipped, 0.3–1.4 × 10⁹ messages,
about 10 M prints. [`itch50_trades`](@ref) prices every displayed execution
off the order book it keeps, emits the printable executions-with-price, the
hidden-order trades and the crosses. Each print is filed with
`exchange = "Q"`, the match number as `id`, the tape from the stock
directory, and conditions that name the kind of execution (`displayed`,
`improved`, `hidden`, `cross_open`, `cross_close`, `cross_halt`,
`cross_intraday`, and `cross` for a cross type the specification does not
define), the aggressor side for displayed executions, and `"I"`
for an odd lot against the symbol's round lot. `"I"` is the condition the
SIP gives the same execution, so `price_forming` treats both alike. The
session date comes from the file name.

**IEX HIST** (`format = :iex`): IEX's T+1 packet captures of its TOPS or
DEEP multicast feed, 0.5–21 GB gzipped. [`iex_hist_trades`](@ref) walks the
pcap or pcapng container, the IEX-TP segments and their messages, decodes
every Trade Report, and files it with `exchange = "V"`, the trade id, and
the set sale-condition flags as the tape's letters (`F`, `T`, `I`, `8`,
`X`). IEX does not publish the listing venue, so `tape` is empty unless
given; the capture clock is never read.

Both readers take a symbol filter, stream their prints in pages, and treat
a broken trade by its id: dropped by default, marked with `"broken"`, or
kept, the first two reading the file twice. The sidecar's `session.source`
table records the file's name, size and SHA-256, the format, and the
reader's statistics (messages, prints, broken, sequence gaps, and whether
the file ends early: inside a record or a gzip member, or before the End of
Messages event that closes every day, which a TOPS 1.5 capture does not carry).
A gzip file with damage zlib detects, or with stray bytes after its gzip data
such as zero padding, fails the import with `IntegrityError`. `keep_raw = false`
drops the day's NDJSON copy after compaction, the vendor file being the record.

The processed tree is keyed by symbol and day with no source dimension, so
an imported day is filed exactly where a capture of that day would be. Give
each source a data tree of its own (`[storage] data_dir`; the `bulk`
subtree may be shared) and keep the SIP tree for captures: `run_import`
refuses to write a (symbol, day) that already exists unless
`replace = true`, which moves the existing files into safesave backups.
