"""
    MarketTickStreamer

Provider-agnostic tick-by-tick market data acquisition for scientific time
series research: live WebSocket streaming, historical REST backfill,
append-only raw persistence, compaction to analysis-ready files, and paced
replay of recorded sessions.

Everything is driven by a TOML configuration (`config/config.toml` in a clone);
credentials come from the environment file it names. Entry points:
[`run_stream`](@ref), [`run_backfill`](@ref), [`run_import`](@ref),
[`replay_source`](@ref), [`follow_source`](@ref), [`compact_raw`](@ref) and
[`read_processed`](@ref).

Plotting is optional. The diagnostic figures ([`session_figure`](@ref),
[`overview_figure`](@ref) and their `save_*` drivers) are implemented by a
package extension that loads with CairoMakie, and the terminal plots of
[`monitor_raw`](@ref) by one that loads with UnicodePlots; neither is a
dependency of the package.
"""
module MarketTickStreamer

# Every name entering this namespace is listed: the test suite asserts with
# ExplicitImports.jl that nothing arrives implicitly, so an import that is no
# longer used, or a new name used without being imported, fails the suite.
using Base64: base64decode, base64encode
using CRC32c: crc32c
using Dates:
    Dates, @dateformat_str, Day, Millisecond, datetime2unix, dayofweek, unix2datetime
using FileWatching: Pidfile
using InteractiveUtils: InteractiveUtils
using LinearAlgebra: LinearAlgebra
using Logging: Logging, ConsoleLogger
using Mmap: Mmap
using Printf: @sprintf
using Random: RandomDevice, Xoshiro
using SHA: sha1, sha256
using Sockets: TCPSocket
using Statistics: Statistics, median
using TOML: TOML

using Arrow: Arrow
using CSV: CSV
using CodecZlib: GzipDecompressorStream, ZlibError
using DataFrames: DataFrames, DataFrame
using DotEnv: DotEnv
using ExceptionUnwrapping: has_wrapped_exception, unwrap_exception_until
using HTTP: HTTP
using JSON: JSON
using LoggingExtras:
    LoggingExtras, EarlyFilteredLogger, FormatLogger, MinLevelLogger, TeeLogger
using PrecompileTools: @compile_workload, @setup_workload
using TimeZones:
    TimeZones,
    @tz_str,
    Date,
    DateTime,
    TimeZone,
    UnhandledTimeError,
    UTC,
    VariableTimeZone,
    ZonedDateTime,
    astimezone,
    first_valid,
    now
using ZipArchives: ZipReader, zip_names, zip_openentry, zip_test_entry

export Config, load_config, load_credentials!
export Trade, Quote, Bar
export rfc3339_to_ns, ns_to_rfc3339, ns_to_datetime, now_ns, trading_date
export trade_to_json, json_to_trade, read_raw, compact_raw
export deduplicate_trades, session_report, coverage_report
export NON_PRICE_CONDITIONS, price_forming, filter_price_forming, observed_round_lot
export tick_bars, volume_bars, dollar_bars, event_bars
export monitor_raw
export replay_source, follow_source, processed_files
export corpus_inventory, eachday, read_processed, trades_table, ProcessedDays
export RestPolicy
export MarketTickStreamerError,
    ResourceError,
    IntegrityError,
    VendorError,
    SessionError,
    CredentialError,
    FatalStreamError
export AbstractProvider, LiveSession, live_source, stop!, tee, snapshots
export AlpacaProvider, BinanceProvider
export market_clock, historical_trades, historical_trade_count, bulk_trades, condition_map
export itch50_trades,
    itch50_date,
    iex_hist_trades,
    iex_hist_date,
    fetch_itch50,
    fetch_iex_hist,
    iex_hist_index
export ProviderSpec, provider_spec, make_provider, exchange_tz, always_open, session_days
export run_stream, run_backfill, run_import, run_entrypoint
export tick_theme,
    session_figure, save_session_figures, overview_figure, save_overview_figures

# The session plumbing: documented and stable under the package's versioning,
# reached qualified. A consumer or operator rarely calls it; the entry points
# above do.
public RawSink,
    open_raw_sink,
    write_batch!,
    close_sink!,
    run_sink!,
    free_disk_gb,
    check_live_heap,
    schedule_close_stop!,
    session_id,
    setup_logging,
    write_session_meta,
    start_session_meta,
    finalize_session_meta,
    reconcile_sessions!,
    acquire_session_lock

# The provider implementer interface beyond the exported names: what an
# adapter in another package defines or calls (see `AbstractProvider`).
public stream_protocol!,
    stream_websocket!,
    feed_delay_ns,
    exchange_day_start_ns,
    spawn_watchdog,
    bump!,
    registered_providers

# Constants the manual documents: the configuration template the package
# installs, and the memory a print takes when a corpus is read into memory.
public DEFAULT_CONFIG, BYTES_PER_PRINT

include("errors.jl")
include("schema.jl")
include("config.jl")
include("diskio.jl")
include("sinks.jl")
include("quality.jl")
include("resample.jl")
include("follow.jl")
include("monitor.jl")
include("corpus.jl")
include("replay.jl")
include("rest.jl")
include("live.jl")
include("providers/alpaca.jl")
include("providers/binance.jl")
include("formats/framing.jl")
include("formats/itch50.jl")
include("formats/iex_hist.jl")
include("pipeline.jl")
include("import.jl")
include("diagnostics.jl")
include("figures.jl")

# A call to a figure function without the extension would otherwise end in a
# bare MethodError on a documented, exported name.
function __init__()
    Base.Experimental.register_error_hint(MethodError) do io, exc, _, _
        if any(f -> exc.f === f, _FIGURE_FUNCTIONS) &&
           Base.get_extension(@__MODULE__, :MarketTickStreamerMakieExt) === nothing
            print(
                io,
                "\nThe figure functions are implemented by a package extension: ",
                "load CairoMakie first (`using CairoMakie`).",
            )
        end
    end
    return nothing
end

# The consumer-facing paths are compiled with the package, so a session's
# first call does not pay for compilation. Measured before this workload, the
# first `compact_raw` took 5 s and the first replay of a processed file 4 s.
# Logging is muted: the workload's own messages would otherwise appear as
# precompilation output.
@setup_workload begin
    trades = [
        Trade(
            "AAPL",
            1_753_886_600_000_000_000 + i * 1_000_000,
            1_753_886_600_100_000_000 + i * 1_000_000,
            100.0 + i,
            10.0,
            "V",
            i == 3 ? ["@", "I"] : ["@"],
            "C",
            i,
        ) for i in 1:20
    ]
    @compile_workload begin
        Logging.with_logger(Logging.NullLogger()) do
            load_config(DEFAULT_CONFIG)
            json_to_trade.(trade_to_json.(trades))
            rfc3339_to_ns("2026-01-02T14:30:00.123456789Z")
            ns_to_rfc3339(trades[1].time_ns)
            trading_date(trades[1].time_ns)
            mktempdir() do dir
                sink = open_raw_sink(dir, "precompile")
                write_batch!(sink, trades)
                close_sink!(sink)
                read_raw(sink.path)
                for format in (:csv, :arrow)
                    files = compact_raw([sink.path], joinpath(dir, string(format)); format)
                    collect(replay_source(files; pace = :max))
                end
                collect(replay_source(sink.path; pace = :max))
                session_report([sink.path])
            end
            filter_price_forming(trades)
            tick_bars(trades, 5)
            volume_bars(trades, 50.0)
            dollar_bars(trades, 5000.0)
            event_bars(trades)
            deduplicate_trades(trades)
        end
    end
end

end # module
