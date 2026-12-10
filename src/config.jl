# TOML configuration loading and validation.
#
# Credentials come from the environment file the configuration names or from
# the process environment.

"""
    Config

Validated, typed view of `config/config.toml`. Constructed via [`load_config`](@ref).
Field groups mirror the TOML tables; see `config/config.toml` for semantics.
A key with a fixed set of values is a `String` in the file and a `Symbol`
here (`processed_format`, `processed_compression`, `replay_pace`,
`replay_clock`, `backfill_source`, `log_level`, `channels`); names from
outside the package (provider, feeds, symbols, paths) stay strings.
"""
Base.@kwdef struct Config
    # [provider]
    provider::String
    feed::String
    # [stream]
    symbols::Vector{String}
    channels::Vector{Symbol}
    require_market_open::Bool
    wait_for_open::Bool
    stop_at_market_close::Bool
    reconnect_max_retries::Int
    reconnect_base_delay_s::Float64
    reconnect_max_delay_s::Float64
    stale_timeout_s::Float64
    # [storage]
    data_dir::String
    raw_dir::String
    processed_dir::String
    bulk_dir::String
    flush_interval_s::Float64
    flush_max_ticks::Int
    processed_format::Symbol
    processed_compression::Symbol
    # [limits]
    max_session_hours::Float64
    max_raw_file_mb::Int
    channel_capacity::Int
    max_symbols::Int
    min_free_disk_gb::Float64
    max_live_heap_mb::Int
    max_open_spill_files::Int
    compact_mem_fraction::Float64
    spill_headroom::Float64
    compact_footprint_factor::Float64
    read_mem_fraction::Float64
    # [replay]
    replay_pace::Symbol
    replay_speed::Float64
    replay_max_gap_s::Float64
    replay_clock::Symbol
    # [backfill]
    backfill_start::Date
    backfill_end::Date
    backfill_feed::String
    backfill_source::Symbol
    backfill_page_limit::Int
    backfill_rate_sleep_s::Float64
    backfill_resume::Bool
    backfill_keep_raw::Bool
    # [rest]
    rest_request_timeout_s::Int
    rest_connect_timeout_s::Int
    rest_max_retries::Int
    rest_max_download_mb_s::Float64
    rest_download_connections::Int
    # [rng]
    rng_seed::Int
    # [monitor]
    monitor_refresh_s::Float64
    monitor_top_symbols::Int
    monitor_rate_window_s::Float64
    # [logging]
    log_level::Symbol
    log_to_file::Bool
    log_dir::String
    # [credentials]
    env_file::String
    # [quality]
    non_price_conditions::Dict{String,Vector{String}}
    # [<provider>] endpoint roots
    endpoints::Dict{String,String}
    # The provider's calendar, which decides the date a print is filed under;
    # a property of the venue, hence not configurable.
    exchange_tz::TimeZone
end

const PROJECT_ROOT = normpath(joinpath(@__DIR__, ".."))

# The longest interval [s] a setting that is slept or drawn may hold: past
# 1.8e16 s a timer's millisecond count overflows, and `inf` has none.
const MAX_INTERVAL_S = 1.0e16

"""
    DEFAULT_CONFIG

Path of the configuration shipped with the package, `config/config.toml`. In a
clone of the repository it is the working configuration; in an installed copy
it is a template to copy from, since the package directory is read-only there.
"""
const DEFAULT_CONFIG = joinpath(PROJECT_ROOT, "config", "config.toml")

# Whether this copy of the package sits in a depot's `packages` tree, i.e. was
# installed by Pkg rather than cloned or developed by path.
_installed_in_depot() =
    any(d -> startswith(PROJECT_ROOT, joinpath(d, "packages", "")), DEPOT_PATH)

# Keys accepted in each configuration table. A table named after a registered
# provider holds string values under the keys of its spec's `endpoint_keys`.
const CONFIG_KEYS = Dict{String,Vector{String}}(
    "provider" => ["name", "feed"],
    "stream" => [
        "symbols",
        "channels",
        "require_market_open",
        "wait_for_open",
        "stop_at_market_close",
        "reconnect_max_retries",
        "reconnect_base_delay_s",
        "reconnect_max_delay_s",
        "stale_timeout_s",
    ],
    "storage" => [
        "data_dir",
        "raw_subdir",
        "processed_subdir",
        "bulk_subdir",
        "flush_interval_s",
        "flush_max_ticks",
        "processed_format",
        "processed_compression",
    ],
    "limits" => [
        "max_session_hours",
        "max_raw_file_mb",
        "channel_capacity",
        "max_symbols",
        "min_free_disk_gb",
        "max_live_heap_mb",
        "max_open_spill_files",
        "compact_mem_fraction",
        "spill_headroom",
        "compact_footprint_factor",
        "read_mem_fraction",
    ],
    "replay" => ["pace", "speed", "max_gap_s", "clock"],
    "backfill" => [
        "start_date",
        "end_date",
        "feed",
        "source",
        "page_limit",
        "rate_limit_sleep_s",
        "resume",
        "keep_raw",
    ],
    "rest" => [
        "request_timeout_s",
        "connect_timeout_s",
        "max_retries",
        "max_download_mb_s",
        "download_connections",
    ],
    "rng" => ["seed"],
    "monitor" => ["refresh_s", "top_symbols", "rate_window_s"],
    "logging" => ["level", "log_to_file", "log_dir"],
    "credentials" => ["env_file"],
    "quality" => ["non_price_conditions"],
)

"""
    _cfg_value(tbl, table, key, T, default) -> T

Read `tbl[key]`, falling back to `default`, and require it to be of type `T`
(one of `Bool`, `Int`, `Float64`, `String`). Throws `ArgumentError` naming
`table.key` otherwise, so a mistyped value cannot reach the pipeline.
"""
function _cfg_value(
    tbl::AbstractDict,
    table::AbstractString,
    key::AbstractString,
    ::Type{Bool},
    default,
)
    v = get(tbl, key, default)
    v isa Bool || throw(ArgumentError("$table.$key must be a boolean, got $(repr(v))"))
    return v::Bool
end

function _cfg_value(
    tbl::AbstractDict,
    table::AbstractString,
    key::AbstractString,
    ::Type{Int},
    default,
)
    v = get(tbl, key, default)
    (v isa Integer && !(v isa Bool)) ||
        throw(ArgumentError("$table.$key must be an integer, got $(repr(v))"))
    return Int(v)
end

function _cfg_value(
    tbl::AbstractDict,
    table::AbstractString,
    key::AbstractString,
    ::Type{Float64},
    default,
)
    v = get(tbl, key, default)
    (v isa Real && !(v isa Bool)) ||
        throw(ArgumentError("$table.$key must be a number, got $(repr(v))"))
    return Float64(v)
end

function _cfg_value(
    tbl::AbstractDict,
    table::AbstractString,
    key::AbstractString,
    ::Type{String},
    default,
)
    v = get(tbl, key, default)
    v isa AbstractString ||
        throw(ArgumentError("$table.$key must be a string, got $(repr(v))"))
    return String(v)
end

# Array-of-strings counterpart of `_cfg_value`.
function _cfg_strings(
    tbl::AbstractDict,
    table::AbstractString,
    key::AbstractString,
    default::Vector{String},
)
    v = get(tbl, key, default)
    # An explicit loop: `all` over a vector of unknown element type infers as
    # a three-valued result, which JET rejects in a boolean context.
    strings = v isa AbstractVector
    if strings
        for x in v
            strings &= x isa AbstractString
        end
    end
    strings ||
        throw(ArgumentError("$table.$key must be an array of strings, got $(repr(v))"))
    return String[String(x) for x in v]
end

# A fresh seed for a configuration that names none: 63 bits from the OS, so
# it fits a TOML integer and the sidecar's config snapshot records it.
_draw_seed() = Int(rand(RandomDevice(), UInt64) >> 1)

"""
    _reject_unknown_keys(raw)

Check the parsed TOML against `CONFIG_KEYS` and the tables of the registered
providers ([`registered_providers`](@ref)), each against its spec's
`endpoint_keys`. Throws `ArgumentError` naming the offending table or key, so
a misspelled entry cannot be silently ignored in favor of a default.
"""
function _reject_unknown_keys(raw::AbstractDict)
    providers = registered_providers()
    for (name, value) in raw
        if haskey(CONFIG_KEYS, name)
            value isa AbstractDict || throw(ArgumentError("[$name] must be a table"))
            known = CONFIG_KEYS[name]
            for key in keys(value)
                key in known || throw(
                    ArgumentError(
                        "unknown config key $name.$key; known keys: $(join(known, ", "))",
                    ),
                )
            end
        elseif name in providers
            value isa AbstractDict || throw(ArgumentError("[$name] must be a table"))
            known = provider_spec(name).endpoint_keys
            for (key, v) in value
                key in known || throw(
                    ArgumentError(
                        "unknown config key $name.$key; known keys: $(join(known, ", "))",
                    ),
                )
                v isa AbstractString ||
                    throw(ArgumentError("$name.$key must be a string, got $(repr(v))"))
            end
        else
            tables = sort!([collect(keys(CONFIG_KEYS)); providers])
            throw(
                ArgumentError(
                    "unknown config table [$name]; known tables: $(join(tables, ", "))",
                ),
            )
        end
    end
    return nothing
end

function _default_config_path()
    _installed_in_depot() && throw(
        ArgumentError(
            "MarketTickStreamer is installed as a package, so its shipped " *
            "configuration is a template and its directory is read-only. Copy " *
            "$(DEFAULT_CONFIG) into your project and pass its path to load_config.",
        ),
    )
    return DEFAULT_CONFIG
end

"""
    load_config(path = DEFAULT_CONFIG) -> Config

Read and validate the TOML configuration. Relative `storage.data_dir`,
`logging.log_dir` and `credentials.env_file` are resolved against the directory
of `path`. Every key is checked for type and documented bounds, and unknown
tables or keys are rejected, so a misspelled key cannot fall back to its default
unnoticed. Throws `ArgumentError` naming the offending key.

The no-argument form reads the configuration shipped with the repository and
suits a clone of it. In an installed copy of the package it throws an
`ArgumentError`: there [`DEFAULT_CONFIG`](@ref) is a read-only template to copy
into a project of your own.
"""
function load_config(path::AbstractString = _default_config_path())
    isfile(path) || throw(ArgumentError("config file not found: $path"))
    config_dir = dirname(abspath(path))
    raw = TOML.parsefile(path)
    _reject_unknown_keys(raw)

    tbl(name) = get(() -> Dict{String,Any}(), raw, name)
    provider = _cfg_value(tbl("provider"), "provider", "name", String, "alpaca")
    provider in registered_providers() || throw(
        ArgumentError(
            "provider.name must be one of " *
            "$(join(map(repr, registered_providers()), ", ")), got \"$provider\"",
        ),
    )
    # Feed names and the calendar come from the provider's spec.
    spec = provider_spec(provider)
    feed = _cfg_value(tbl("provider"), "provider", "feed", String, first(spec.feeds))
    feed in spec.feeds || throw(
        ArgumentError(
            "provider.feed must be one of $(join(map(repr, spec.feeds), ", ")) " *
            "for provider \"$provider\", got \"$feed\"",
        ),
    )

    st = tbl("stream")
    symbols = _cfg_strings(st, "stream", "symbols", String[])
    isempty(symbols) && throw(ArgumentError("stream.symbols must not be empty"))
    channels = unique(_cfg_strings(st, "stream", "channels", ["trades"]))
    bad = setdiff(channels, ("trades", "quotes", "bars"))
    isempty(bad) || throw(ArgumentError("stream.channels contains unknown entries: $bad"))
    max_retries = _cfg_value(st, "stream", "reconnect_max_retries", Int, 10)
    max_retries >= 0 ||
        throw(ArgumentError("stream.reconnect_max_retries must be >= 0, got $max_retries"))
    base_delay = _cfg_value(st, "stream", "reconnect_base_delay_s", Float64, 1.0)
    base_delay > 0 ||
        throw(ArgumentError("stream.reconnect_base_delay_s must be > 0, got $base_delay"))
    max_delay = _cfg_value(st, "stream", "reconnect_max_delay_s", Float64, 60.0)
    max_delay >= base_delay || throw(
        ArgumentError(
            "stream.reconnect_max_delay_s must be >= stream.reconnect_base_delay_s, " *
            "got $max_delay",
        ),
    )
    stale_timeout = _cfg_value(st, "stream", "stale_timeout_s", Float64, 120.0)
    # A day bounds it: beyond that a session has no use for the watchdog, and
    # a timer of `Inf` or anything near it cannot be armed.
    0 < stale_timeout <= 86_400 || throw(
        ArgumentError("stream.stale_timeout_s must be in (0, 86400], got $stale_timeout"),
    )

    sto = tbl("storage")
    data_dir = _resolve(_cfg_value(sto, "storage", "data_dir", String, "data"), config_dir)
    fmt = _cfg_value(sto, "storage", "processed_format", String, "csv")
    fmt in ("csv", "arrow") || throw(
        ArgumentError(
            "storage.processed_format must be \"csv\" or \"arrow\", got \"$fmt\"",
        ),
    )
    compression = _cfg_value(sto, "storage", "processed_compression", String, "none")
    compression in ("none", "zstd", "lz4") || throw(
        ArgumentError(
            "storage.processed_compression must be one of \"none\", \"zstd\", " *
            "\"lz4\", got \"$compression\"",
        ),
    )
    (compression == "none" || fmt == "arrow") || throw(
        ArgumentError(
            "storage.processed_compression = \"$compression\" needs " *
            "storage.processed_format = \"arrow\"",
        ),
    )
    flush_interval = _cfg_value(sto, "storage", "flush_interval_s", Float64, 30.0)
    flush_interval > 0 ||
        throw(ArgumentError("storage.flush_interval_s must be > 0, got $flush_interval"))
    flush_max_ticks = _cfg_value(sto, "storage", "flush_max_ticks", Int, 5000)
    flush_max_ticks >= 1 ||
        throw(ArgumentError("storage.flush_max_ticks must be >= 1, got $flush_max_ticks"))

    lim = tbl("limits")
    max_symbols = _cfg_value(lim, "limits", "max_symbols", Int, 30)
    max_symbols >= 1 ||
        throw(ArgumentError("limits.max_symbols must be >= 1, got $max_symbols"))
    length(symbols) <= max_symbols || throw(
        ArgumentError(
            "stream.symbols has $(length(symbols)) entries but limits.max_symbols = $max_symbols",
        ),
    )
    max_session_hours = _cfg_value(lim, "limits", "max_session_hours", Float64, 8.0)
    # The deadline is an Int64 of nanoseconds since the epoch, which runs out
    # about 2e6 hours from now.
    0 < max_session_hours < 1e6 || throw(
        ArgumentError(
            "limits.max_session_hours must be > 0 and below 1e6, got $max_session_hours",
        ),
    )
    max_raw_file_mb = _cfg_value(lim, "limits", "max_raw_file_mb", Int, 1024)
    max_raw_file_mb >= 1 ||
        throw(ArgumentError("limits.max_raw_file_mb must be >= 1, got $max_raw_file_mb"))
    channel_capacity = _cfg_value(lim, "limits", "channel_capacity", Int, 100_000)
    channel_capacity >= 1 ||
        throw(ArgumentError("limits.channel_capacity must be >= 1, got $channel_capacity"))
    min_free_disk_gb = _cfg_value(lim, "limits", "min_free_disk_gb", Float64, 2.0)
    min_free_disk_gb >= 0 ||
        throw(ArgumentError("limits.min_free_disk_gb must be >= 0, got $min_free_disk_gb"))
    max_resident = _cfg_value(lim, "limits", "max_live_heap_mb", Int, 4096)
    max_resident > 0 ||
        throw(ArgumentError("limits.max_live_heap_mb must be > 0, got $max_resident"))
    max_open_spill_files = _cfg_value(lim, "limits", "max_open_spill_files", Int, 256)
    max_open_spill_files >= 1 || throw(
        ArgumentError(
            "limits.max_open_spill_files must be >= 1, got $max_open_spill_files",
        ),
    )
    compact_mem_fraction = _cfg_value(lim, "limits", "compact_mem_fraction", Float64, 0.5)
    0 < compact_mem_fraction <= 1 || throw(
        ArgumentError(
            "limits.compact_mem_fraction must be in (0, 1], got $compact_mem_fraction",
        ),
    )
    spill_headroom = _cfg_value(lim, "limits", "spill_headroom", Float64, 1.1)
    spill_headroom >= 1 ||
        throw(ArgumentError("limits.spill_headroom must be >= 1, got $spill_headroom"))
    compact_footprint_factor =
        _cfg_value(lim, "limits", "compact_footprint_factor", Float64, 4.0)
    compact_footprint_factor > 0 || throw(
        ArgumentError(
            "limits.compact_footprint_factor must be > 0, got $compact_footprint_factor",
        ),
    )
    read_mem_fraction = _cfg_value(lim, "limits", "read_mem_fraction", Float64, 0.5)
    0 < read_mem_fraction <= 1 || throw(
        ArgumentError("limits.read_mem_fraction must be in (0, 1], got $read_mem_fraction"),
    )

    rep = tbl("replay")
    pace = _cfg_value(rep, "replay", "pace", String, "recorded")
    pace in ("recorded", "max") ||
        throw(ArgumentError("replay.pace must be \"recorded\" or \"max\", got \"$pace\""))
    replay_speed = _cfg_value(rep, "replay", "speed", Float64, 1.0)
    replay_speed > 0 || throw(ArgumentError("replay.speed must be > 0, got $replay_speed"))
    replay_max_gap_s = _cfg_value(rep, "replay", "max_gap_s", Float64, Inf)
    replay_max_gap_s > 0 ||
        throw(ArgumentError("replay.max_gap_s must be positive, got $replay_max_gap_s"))
    replay_clock = _cfg_value(rep, "replay", "clock", String, "auto")
    replay_clock in ("auto", "recv", "exchange") || throw(
        ArgumentError(
            "replay.clock must be one of \"auto\", \"recv\", \"exchange\", " *
            "got \"$replay_clock\"",
        ),
    )

    bf = tbl("backfill")
    exchange_today = Date(now(spec.tz))
    config_date(v, key) =
        v isa AbstractString ? _resolve_config_date(String(v), key, exchange_today) :
        v isa Date ? _timestamped(v, string(v), key) :
        throw(ArgumentError("$key must be a date string or a TOML date, got $(repr(v))"))
    bf_start = config_date(get(bf, "start_date", "today-1d"), "backfill.start_date")
    bf_end = config_date(get(bf, "end_date", string(bf_start)), "backfill.end_date")
    bf_start <= bf_end || throw(ArgumentError("backfill.start_date is after end_date"))
    # TimeZones.jl tabulates the transitions of a zone with daylight saving
    # time up to a horizon year; the request window of a later day cannot be
    # built, and the backfill fails there. Warned, not refused: such a
    # configuration loaded before.
    _tz_covers(spec.tz, bf_end + Day(1)) ||
        @warn "backfill.end_date = $bf_end lies past the time-zone rules " *
              "TimeZones.jl tabulates for $(spec.tz); the backfill fails with " *
              "UnhandledTimeError at the first day past them"
    bf_source = _cfg_value(bf, "backfill", "source", String, "rest")
    bf_source in ("rest", "bulk") || throw(
        ArgumentError("backfill.source must be \"rest\" or \"bulk\", got \"$bf_source\""),
    )
    bf_source == "bulk" &&
        isempty(spec.bulk_feeds) &&
        throw(
            ArgumentError(
                "backfill.source = \"bulk\" is not available for provider \"$provider\": " *
                "it publishes no bulk files",
            ),
        )
    source_feeds = bf_source == "bulk" ? spec.bulk_feeds : spec.backfill_feeds
    # Without the key: the provider's last REST feed where the source carries
    # it, else the source's first. A provider without historical feeds has
    # none to name, and its configuration loads for streaming alone.
    rest_feeds = filter(in(source_feeds), spec.backfill_feeds)
    default_feed =
        !isempty(rest_feeds) ? last(rest_feeds) :
        !isempty(source_feeds) ? first(source_feeds) : ""
    bf_feed = _cfg_value(bf, "backfill", "feed", String, default_feed)
    (bf_feed in source_feeds || (isempty(source_feeds) && !haskey(bf, "feed"))) || throw(
        ArgumentError(
            isempty(source_feeds) ?
            "backfill.feed = \"$bf_feed\", but provider \"$provider\" has no historical feed" :
            "backfill.feed must be one of $(join(map(repr, source_feeds), ", ")) for " *
            "provider \"$provider\" with backfill.source = \"$bf_source\", got \"$bf_feed\"",
        ),
    )
    page_limit = _cfg_value(bf, "backfill", "page_limit", Int, spec.max_page_limit)
    1 <= page_limit <= spec.max_page_limit || throw(
        ArgumentError(
            "backfill.page_limit must be in 1:$(spec.max_page_limit) " *
            "for provider \"$provider\", got $page_limit",
        ),
    )
    rate_sleep = _cfg_value(bf, "backfill", "rate_limit_sleep_s", Float64, 0.35)
    # A pause that is not finite would be refused in the middle of the run
    # (`_sleep_often`); the bound is that of every interval of a configuration.
    0 <= rate_sleep <= MAX_INTERVAL_S || throw(
        ArgumentError("backfill.rate_limit_sleep_s must be in [0, 1e16], got $rate_sleep"),
    )
    keep_raw = _cfg_value(bf, "backfill", "keep_raw", Bool, true)
    keep_raw ||
        bf_source == "bulk" ||
        throw(
            ArgumentError(
                "backfill.keep_raw = false requires backfill.source = \"bulk\": " *
                "the raw files are the only record of a REST backfill",
            ),
        )

    rst = tbl("rest")
    rest_request_timeout = _cfg_value(rst, "rest", "request_timeout_s", Int, 30)
    rest_request_timeout >= 1 || throw(
        ArgumentError("rest.request_timeout_s must be >= 1, got $rest_request_timeout"),
    )
    rest_connect_timeout = _cfg_value(rst, "rest", "connect_timeout_s", Int, 10)
    rest_connect_timeout >= 1 || throw(
        ArgumentError("rest.connect_timeout_s must be >= 1, got $rest_connect_timeout"),
    )
    rest_max_retries = _cfg_value(rst, "rest", "max_retries", Int, 5)
    rest_max_retries >= 0 ||
        throw(ArgumentError("rest.max_retries must be >= 0, got $rest_max_retries"))
    rest_max_download = _cfg_value(rst, "rest", "max_download_mb_s", Float64, 0.0)
    (isfinite(rest_max_download) && rest_max_download >= 0) || throw(
        ArgumentError(
            "rest.max_download_mb_s must be a finite number >= 0 (0 = no cap), got $rest_max_download",
        ),
    )
    rest_download_connections = _cfg_value(rst, "rest", "download_connections", Int, 1)
    1 <= rest_download_connections <= MAX_DOWNLOAD_CONNECTIONS || throw(
        ArgumentError(
            "rest.download_connections must be in 1:$MAX_DOWNLOAD_CONNECTIONS, got $rest_download_connections",
        ),
    )

    rng_seed = _cfg_value(tbl("rng"), "rng", "seed", Int, _draw_seed())
    rng_seed >= 0 || throw(ArgumentError("rng.seed must be >= 0, got $rng_seed"))

    mon = tbl("monitor")
    mon_refresh = _cfg_value(mon, "monitor", "refresh_s", Float64, 2.0)
    0 < mon_refresh <= MAX_INTERVAL_S ||
        throw(ArgumentError("monitor.refresh_s must be in (0, 1e16], got $mon_refresh"))
    mon_top = _cfg_value(mon, "monitor", "top_symbols", Int, 10)
    mon_top >= 1 || throw(ArgumentError("monitor.top_symbols must be >= 1, got $mon_top"))
    mon_window = _cfg_value(mon, "monitor", "rate_window_s", Float64, 300.0)
    mon_refresh <= mon_window <= MAX_INTERVAL_S || throw(
        ArgumentError(
            "monitor.rate_window_s must be >= monitor.refresh_s and <= 1e16, got $mon_window",
        ),
    )

    lg = tbl("logging")
    level = _cfg_value(lg, "logging", "level", String, "info")
    level in ("debug", "info", "warn", "error") || throw(
        ArgumentError(
            "logging.level must be one of \"debug\", \"info\", \"warn\", \"error\", " *
            "got \"$level\"",
        ),
    )

    cr = tbl("credentials")
    env_file = _cfg_value(cr, "credentials", "env_file", String, ".env")
    isempty(env_file) && throw(
        ArgumentError("credentials.env_file must be non-empty, got $(repr(env_file))"),
    )

    # Sale-condition sets are config-driven because they change which prints
    # count as price-forming, which is a scientific choice; the default lands
    # in every session sidecar with the rest of the configuration.
    qual = get(tbl("quality"), "non_price_conditions", nothing)
    non_price = if qual === nothing
        deepcopy(NON_PRICE_CONDITIONS)
    else
        qual isa AbstractDict || throw(
            ArgumentError(
                "quality.non_price_conditions must be a table of tape = [codes], got $(repr(qual))",
            ),
        )
        d = Dict{String,Vector{String}}()
        for (tape, codes) in qual
            codes isa AbstractVector || throw(
                ArgumentError(
                    "quality.non_price_conditions.$tape must be an array of condition codes",
                ),
            )
            for c in codes
                (c isa AbstractString && !isempty(c)) || throw(
                    ArgumentError(
                        "quality.non_price_conditions.$tape must contain non-empty strings, got $(repr(c))",
                    ),
                )
            end
            d[String(tape)] = String[String(c) for c in codes]
        end
        d
    end

    endpoints = Dict{String,String}(k => String(v) for (k, v) in tbl(provider))

    # Accepted, as they were before 2.1, but almost certainly not meant;
    # rejecting them would break a configuration that loads today.
    require_open = _cfg_value(st, "stream", "require_market_open", Bool, true)
    wait_open = _cfg_value(st, "stream", "wait_for_open", Bool, false)
    isempty(channels) &&
        @warn "stream.channels is empty: a live session subscribes to nothing" config = path
    wait_open &&
        !require_open &&
        @warn "stream.wait_for_open has no effect without stream.require_market_open" config =
            path
    subdirs = [
        _cfg_value(sto, "storage", k, String, d) for (k, d) in (
            ("raw_subdir", "raw"),
            ("processed_subdir", "processed"),
            ("bulk_subdir", "bulk"),
        )
    ]
    raw_subdir, processed_subdir, bulk_subdir = subdirs
    allunique(rstrip.(normpath.(subdirs), '/')) ||
        @warn "storage.raw_subdir, processed_subdir and bulk_subdir are not distinct" subdirs config =
            path

    return Config(;
        provider = provider,
        feed = feed,
        symbols = symbols,
        channels = Symbol.(channels),
        require_market_open = require_open,
        wait_for_open = wait_open,
        stop_at_market_close = _cfg_value(st, "stream", "stop_at_market_close", Bool, true),
        reconnect_max_retries = max_retries,
        reconnect_base_delay_s = base_delay,
        reconnect_max_delay_s = max_delay,
        stale_timeout_s = stale_timeout,
        data_dir = data_dir,
        raw_dir = joinpath(data_dir, raw_subdir),
        processed_dir = joinpath(data_dir, processed_subdir),
        bulk_dir = joinpath(data_dir, bulk_subdir),
        flush_interval_s = flush_interval,
        flush_max_ticks = flush_max_ticks,
        processed_format = Symbol(fmt),
        processed_compression = Symbol(compression),
        max_session_hours = max_session_hours,
        max_raw_file_mb = max_raw_file_mb,
        channel_capacity = channel_capacity,
        max_symbols = max_symbols,
        min_free_disk_gb = min_free_disk_gb,
        max_live_heap_mb = max_resident,
        max_open_spill_files = max_open_spill_files,
        compact_mem_fraction = compact_mem_fraction,
        spill_headroom = spill_headroom,
        compact_footprint_factor = compact_footprint_factor,
        read_mem_fraction = read_mem_fraction,
        replay_pace = Symbol(pace),
        replay_speed = replay_speed,
        replay_max_gap_s = replay_max_gap_s,
        replay_clock = Symbol(replay_clock),
        backfill_start = bf_start,
        backfill_end = bf_end,
        backfill_feed = bf_feed,
        backfill_source = Symbol(bf_source),
        backfill_page_limit = page_limit,
        backfill_rate_sleep_s = rate_sleep,
        backfill_resume = _cfg_value(bf, "backfill", "resume", Bool, true),
        backfill_keep_raw = keep_raw,
        rest_request_timeout_s = rest_request_timeout,
        rest_connect_timeout_s = rest_connect_timeout,
        rest_max_retries = rest_max_retries,
        rest_max_download_mb_s = rest_max_download,
        rest_download_connections = rest_download_connections,
        rng_seed = rng_seed,
        monitor_refresh_s = mon_refresh,
        monitor_top_symbols = mon_top,
        monitor_rate_window_s = mon_window,
        log_level = Symbol(level),
        log_to_file = _cfg_value(lg, "logging", "log_to_file", Bool, true),
        log_dir = _resolve(
            _cfg_value(lg, "logging", "log_dir", String, "logs"),
            config_dir,
        ),
        env_file = _resolve(env_file, config_dir),
        non_price_conditions = non_price,
        endpoints = endpoints,
        exchange_tz = spec.tz,
    )
end

# Relative paths in a configuration are relative to the file that states
# them, which keeps a config meaningful wherever the package is installed.
_resolve(p::AbstractString, base::AbstractString) =
    isabspath(p) ? String(p) : normpath(joinpath(base, p))

"""
    _resolve_config_date(spec, key, reference) -> Date

Resolve a configured calendar date. Accepts an ISO date (`"2026-08-12"`) or a
sentinel relative to `reference`: `"today"`, or `"today-<N>d"` with `N` a
non-negative integer number of calendar days. Sentinels keep a committed
configuration from going stale; they count calendar days, not trading days, so
a window may resolve onto a weekend or holiday and yield no prints. Throws
`ArgumentError` naming `key` on any other value, and on a date outside the
years 1678 to 2261, the whole years a nanosecond timestamp spans.
"""
function _resolve_config_date(spec::AbstractString, key::AbstractString, reference::Date)
    # `\z` and `[0-9]`: `$` also matches before a final newline, and `\d` any
    # Unicode digit.
    m = match(r"^today(?:-([0-9]+)d)?\z", spec)
    if m !== nothing
        back = m[1]
        n = back === nothing ? 0 : tryparse(Int, back)
        n === nothing &&
            throw(ArgumentError("$key counts more days back than an Int holds: \"$spec\""))
        return _timestamped(reference - Day(n), spec, key)
    end
    # `tryparse(Date, _)` alone takes any run of digits as a year, "20260812"
    # included, so the form is checked first. A year alone, or a year and a
    # month, parses as the first day of that period: it loaded before 2.2.1 and
    # still does, with a warning, since it is hardly what was meant. Month and
    # day may lack their leading zero.
    whole = occursin(r"^[0-9]{4}-[0-9]{1,2}-[0-9]{1,2}\z", spec)
    short = occursin(r"^[0-9]{4}(-[0-9]{1,2})?\z", spec)
    d = whole || short ? tryparse(Date, spec) : nothing
    d === nothing && throw(
        ArgumentError(
            "$key must be an ISO date \"YYYY-MM-DD\" or a sentinel " *
            "\"today\" / \"today-<N>d\", got \"$spec\"",
        ),
    )
    short && @warn "$key = \"$spec\" names no day and is read as $d; write the date in full"
    return _timestamped(d, spec, key)
end

# The whole years inside the span of an `Int64` nanosecond timestamp, which
# runs from 1677-09-21 to 2262-04-11. The few days at either end of the span
# that would fit too are refused with the years outside it; no venue has them.
const TIMESTAMP_YEARS = 1678:2261

# `d` when a request window on that day can be written in nanoseconds since
# the epoch. On a day outside the range the window's bounds wrap around.
function _timestamped(d::Date, spec::AbstractString, key::AbstractString)
    Date(first(TIMESTAMP_YEARS), 1, 1) <= d <= Date(last(TIMESTAMP_YEARS), 12, 31) || throw(
        ArgumentError(
            "$key must lie in $(first(TIMESTAMP_YEARS))-01-01 to " *
            "$(last(TIMESTAMP_YEARS))-12-31, the whole years a nanosecond " *
            "timestamp spans, got \"$spec\"",
        ),
    )
    return d
end

# Whether the rules of `tz` cover local midnight of `d`: TimeZones.jl throws
# `UnhandledTimeError` for an instant past the transitions it tabulates.
function _tz_covers(tz::TimeZone, d::Date)
    try
        _zoned(DateTime(d), tz)
        return true
    catch e
        e isa UnhandledTimeError || rethrow()
        return false
    end
end

load_credentials!(cfg::Config) =
    load_credentials!(provider_spec(cfg.provider).credential_keys; env_path = cfg.env_file)

"""
    load_credentials!(cfg::Config) -> Dict{String,String}
    load_credentials!(names; env_path) -> Dict{String,String}

The values of the environment variables `names`, keyed by name; for a
`Config`, the configured provider's `credential_keys` from the environment
file `credentials.env_file`. The file, when it exists, is loaded into the
process environment first, without overriding variables already set. Throws
a [`CredentialError`](@ref) listing the variables still missing. A provider
without credential keys gets an empty `Dict`, and the file is not read.

```julia
c = load_credentials!(cfg)          # Alpaca: "ALPACA_API_KEY_ID", "ALPACA_SECRET_KEY"
c["ALPACA_API_KEY_ID"]
```
"""
function load_credentials!(
    names::AbstractVector{<:AbstractString};
    env_path::AbstractString,
)
    creds = Dict{String,String}()
    isempty(names) && return creds
    if isfile(env_path)
        Sys.isunix() &&
            (filemode(env_path) & 0o044) != 0 &&
            @warn "credentials file is group- or world-readable; chmod 600 recommended" env_path
        DotEnv.load!(env_path; override = false)
    end
    missing_keys = String[]
    for n in names
        v = get(ENV, n, "")
        isempty(v) ? push!(missing_keys, String(n)) : (creds[String(n)] = v)
    end
    isempty(missing_keys) || throw(
        CredentialError(
            missing_keys,
            "missing credentials: $(join(missing_keys, ", ")). " *
            "Provide them in $env_path or the environment (see .env.example).",
        ),
    )
    return creds
end
