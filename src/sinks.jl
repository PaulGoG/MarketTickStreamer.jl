# Persistence: append-only raw NDJSON sink + compaction to analysis files.
#
# Layer 1 (raw)      : one NDJSON line per normalized Trade, appended in timed
#                      batches. Session-stamped filenames, never overwritten,
#                      rolled at limits.max_raw_file_mb. Line-by-line recovery.
# Layer 2 (processed): per-symbol, per-trading-day CSV or Arrow produced by
#                      [`compact_raw`](@ref) for the analysis pipeline.

"""
    trade_to_json(t::Trade) -> String

Serialize a `Trade` to a single NDJSON line (no trailing newline). Timestamps
stay Int64 nanoseconds, so the round-trip through [`json_to_trade`](@ref) is
lossless.
"""
trade_to_json(t::Trade) = JSON.json((
    symbol = t.symbol,
    time_ns = t.time_ns,
    recv_ns = t.recv_ns,
    price = t.price,
    size = t.size,
    exchange = t.exchange,
    conditions = t.conditions,
    tape = t.tape,
    id = t.id,
))

# Typed parsing straight into the struct, with no intermediate object: about
# four times faster than building a generic object and converting each field.
# SubStrings of a large parent (lines split from a bulk-read file) parse at the
# same cost as Strings; bench/ keeps the pair as a regression sentinel.
"""
    json_to_trade(line) -> Trade

Parse one NDJSON line written by [`trade_to_json`](@ref) back into a `Trade`.
Keys are matched to the fields of `Trade` by name; a line with a missing key,
a value of the wrong type or a truncated body throws.
"""
json_to_trade(line::AbstractString) = JSON.parse(line, Trade)

"""
    RawSink

Append-only NDJSON writer with size-based file rolling. Create with
[`open_raw_sink`](@ref); feed via [`write_batch!`](@ref); always
[`close_sink!`](@ref) (final flush) on shutdown.
"""
mutable struct RawSink
    dir::String
    prefix::String
    max_bytes::Int64
    part::Int
    path::String
    io::_CheckedWriter{IOStream}
    bytes::Int64
end

# First part number >= `part` whose file does not exist yet, with its path.
function _fresh_part(dir::AbstractString, prefix::AbstractString, part::Integer)
    path = joinpath(dir, "$(prefix)_part$(lpad(part, 3, '0')).jsonl")
    while isfile(path)
        part += 1
        path = joinpath(dir, "$(prefix)_part$(lpad(part, 3, '0')).jsonl")
    end
    return part, path
end

"""
    open_raw_sink(dir, prefix; max_mb = 1024) -> RawSink

Open a fresh raw NDJSON file `dir/prefix_partNNN.jsonl`. Existing files are
never reopened or overwritten; a new part number is chosen past any that
already exist.
"""
function open_raw_sink(dir::AbstractString, prefix::AbstractString; max_mb::Integer = 1024)
    mkpath(dir)
    part, path = _fresh_part(dir, prefix, 1)
    return RawSink(
        String(dir),
        String(prefix),
        Int64(max_mb) * 1024 * 1024,
        part,
        path,
        _CheckedWriter(_open_checked(path, "a"), path),
        0,
    )
end

function _roll!(s::RawSink)
    close(s.io)
    s.part, s.path = _fresh_part(s.dir, s.prefix, s.part + 1)
    s.io = _CheckedWriter(_open_checked(s.path, "a"), s.path)
    s.bytes = 0
    return s
end

"""
    write_batch!(s::RawSink, trades) -> RawSink

Append a batch of trades as NDJSON lines. The lines reach the file in blocks
of 64 KiB and at the end of the batch, not line by line. Rolls to a new part
once a batch brings the file to the size limit; a batch is not split.

The batch has reached the file when the call returns. A file that cannot take
it (a full disk, a quota, a size limit) throws [`ResourceError`](@ref); the
part then holds the lines that fit, the last of them possibly cut.
"""
function write_batch!(s::RawSink, trades::AbstractVector{Trade})
    isempty(trades) && return s
    for t in trades
        line = trade_to_json(t)
        println(s.io, line)
        s.bytes += sizeof(line) + 1
    end
    flush(s.io)
    s.bytes >= s.max_bytes && _roll!(s)
    return s
end

"""
    close_sink!(s::RawSink) -> Nothing

Write what the sink still holds and close its file. A file that cannot take it
is closed all the same and [`ResourceError`](@ref) is thrown. An interrupt
leaves the part open with what the sink still holds, and the call can be
repeated; one that arrives during a write the file cannot take is thrown in
place of the `ResourceError`. The file is never reopened, and the sink takes
no further writes. A part the sink opened and never wrote to (the part after a
roll that ended the session, or the only part of a session without prints) is
removed: an empty part carries nothing, and one left behind reads as the stub
of an aborted session.
"""
function close_sink!(s::RawSink)
    close(s.io)
    s.bytes == 0 && filesize(s.path) == 0 && rm(s.path; force = true)
    return nothing
end

"""
    run_sink!(ch::Channel{Trade}, sink::RawSink;
              flush_interval_s = 30.0, flush_max_ticks = 5000,
              on_flush = nothing) -> Int

Consumer loop: drain `ch` into an in-memory batch and persist whenever the
batch reaches `flush_max_ticks` or `flush_interval_s` elapses with pending
data. Returns the total number of trades written. Terminates (after a final
flush) once `ch` is closed and fully drained. Closing the channel is the
shutdown signal; no lock or flag is involved.

`on_flush(n_batch, n_total)` is called after each disk write (for logging).
"""
function run_sink!(
    ch::Channel{Trade},
    sink::RawSink;
    flush_interval_s::Real = 30.0,
    flush_max_ticks::Integer = 5000,
    on_flush = nothing,
)
    buf = Trade[]
    last_flush = time()
    total = 0
    while true
        closed = false
        while isready(ch) && length(buf) < flush_max_ticks
            t = try
                take!(ch)
            catch e
                # Closed with a put! still pending, which `isready` counted:
                # nothing more arrives.
                (e isa InvalidStateException && !isopen(ch)) || rethrow()
                closed = true
                break
            end
            push!(buf, t)
        end
        closed && break
        if length(buf) >= flush_max_ticks ||
           (!isempty(buf) && time() - last_flush >= flush_interval_s)
            total = _flush_buffer!(sink, buf, total, on_flush)
            last_flush = time()
        end
        if !isready(ch)
            if !isopen(ch)
                # A put! can land between the two tests; after the close none can.
                isready(ch) || break
                continue
            end
            sleep(0.05)          # idle poll; granularity ≪ flush interval
        end
    end
    isempty(buf) || (total = _flush_buffer!(sink, buf, total, on_flush))
    return total
end

# Write the buffered batch, report it and empty the buffer. Returns the new
# total: a closure reassigning the caller's counters would box them.
function _flush_buffer!(sink::RawSink, buf::Vector{Trade}, total::Int, on_flush)
    write_batch!(sink, buf)
    total += length(buf)
    on_flush === nothing || on_flush(length(buf), total)
    empty!(buf)
    return total
end

"""
    read_raw(paths) -> Vector{Trade}

Load one or more raw NDJSON files into memory. Corrupt lines, such as a
partial last line after a hard kill, are skipped and their count is reported
by a `@warn`.
"""
function read_raw(paths::AbstractVector{<:AbstractString})
    trades = Trade[]
    for p in paths
        n_corrupt = 0
        for line in eachline(p)
            isempty(strip(line)) && continue
            try
                push!(trades, json_to_trade(line))
            catch e
                # An interrupt landing mid-parse is not a corrupt line.
                e isa InterruptException && rethrow()
                n_corrupt += 1
            end
        end
        n_corrupt > 0 && @warn "skipped corrupt lines" file = p count = n_corrupt
    end
    return trades
end

read_raw(path::AbstractString) = read_raw([path])

# Columns of a processed file that repeat a handful of values a million times
# over. Arrow stores them dictionary-encoded: 44 B per print against 65 B on
# a liquid US equity day, at unchanged read cost, and they read back as
# ordinary string vectors.
const DICTIONARY_COLUMNS = (:symbol, :exchange, :conditions, :tape)

"""
    trades_table(trades) -> DataFrame

Prints as a `DataFrame` in the processed-file schema, one row per print in
the order given: `symbol`, `time_ns`, `recv_ns`, `price`, `size`,
`exchange`, `conditions` (the codes joined with `|`, empty for none), `tape`,
`id`. The columnar form of a selection, and what [`compact_raw`](@ref)
writes.
"""
function trades_table(trades::AbstractVector{Trade})
    return DataFrame(
        symbol = [t.symbol for t in trades],
        time_ns = [t.time_ns for t in trades],
        recv_ns = [t.recv_ns for t in trades],
        price = [t.price for t in trades],
        size = [t.size for t in trades],
        exchange = [t.exchange for t in trades],
        conditions = [join(t.conditions, "|") for t in trades],
        tape = [t.tape for t in trades],
        id = [t.id for t in trades],
    )
end

# Sort one (symbol, day) group by exchange time and write it to the
# processed tree with safesave semantics. Returns the path written.
function _write_group(
    trades::Vector{Trade},
    out_dir::AbstractString,
    sym::AbstractString,
    date::Date,
    format::Symbol,
    compression::Symbol = :none;
    incomplete::Union{Nothing,AbstractString} = nothing,
)
    ts = sort(trades; by = t -> t.time_ns)
    out = trades_table(ts)
    dir = joinpath(out_dir, sym)
    mkpath(dir)
    path = joinpath(dir, "$(date).$(format)")
    marker = _marker_path(path)
    # The marker goes first, so a partial day is never on disk unmarked; a
    # whole day clears it once its file is in place.
    incomplete === nothing || _write_marker(marker, incomplete)
    written = _write_day(path, out, format, compression)
    incomplete === nothing && rm(marker; force = true)
    _retire_other_format!(dir, date, format)
    return written
end

# A day has one file. Written in the other format than the one on disk (the
# configured format changed between two compactions), it supersedes that
# file, which goes to its own format's backups; its marker, which described
# it as the day's file, is removed. Left in place, the day would be read
# twice. The backup slot is claimed as for any displaced file.
function _retire_other_format!(dir::AbstractString, date::Date, format::Symbol)
    other = joinpath(dir, "$(date).$(format === :csv ? "arrow" : "csv")")
    isfile(other) || return nothing
    _backup!(other)
    rm(other)
    rm(_marker_path(other); force = true)
    return nothing
end

# The day's file, written through a `_CheckedWriter`: `CSV.write` does not look
# at the counts of its writes, and on a disk that could not take the file it
# returned as on success with a cut file, which then took the day's name. Here
# such a write throws `ResourceError` and `_safesave` leaves the day as it was.
function _write_day(path::AbstractString, out, format::Symbol, compression::Symbol)
    return _safesave(path) do tmp
        if format === :csv
            _checked_open(io -> CSV.write(io, out), tmp)
        else
            for c in DICTIONARY_COLUMNS
                out[!, c] = Arrow.DictEncode(out[!, c])
            end
            # Arrow.jl needs `position` of its stream and writes from a task of its
            # own: the file is built in memory and written in one piece. An
            # uncompressed file takes about 44 bytes per print: sized for that at
            # once, the buffer is not copied as it grows.
            buf =
                compression === :none ?
                IOBuffer(; sizehint = 48 * size(out, 1) + CHECKED_BLOCK_BYTES) : IOBuffer()
            Arrow.write(
                buf,
                out;
                file = true,
                compress = compression === :none ? nothing : compression,
            )
            _checked_open(io -> write(io, take!(buf)), tmp)
        end
    end
end

# CSV type detection would read a column holding only numeric condition codes
# ("4", "7") as integers, and an exchange column of "1"s likewise; the string
# columns are therefore declared.
const PROCESSED_STRING_COLUMNS =
    Dict(:symbol => String, :exchange => String, :conditions => String, :tape => String)

# One processed per-day file (CSV or Arrow) → DataFrame; the inverse of
# `_write_group`. Empty text reads back as "" from Arrow and from CSV.jl 1.x,
# which quotes it, but as `missing` from a file CSV.jl 0.10 wrote unquoted.
_read_processed(path::AbstractString) =
    endswith(path, ".arrow") ? DataFrame(Arrow.Table(path)) :
    CSV.read(path, DataFrame; types = PROCESSED_STRING_COLUMNS)

# The prints of several processed files, in the order given.
function _trades_from_processed(paths::AbstractVector{<:AbstractString})
    trades = Trade[]
    for path in paths
        append!(trades, _trades_from_processed(path))
    end
    return trades
end

# The prints of one processed file, in file order (ascending `time_ns`).
function _trades_from_processed(path::AbstractString)
    df = _read_processed(path)
    return _columns_to_trades(
        df.symbol,
        df.time_ns,
        df.recv_ns,
        df.price,
        df.size,
        df.exchange,
        df.conditions,
        df.tape,
        df.id,
    )
end

_text(x) = ismissing(x) ? "" : String(x)

# Function barrier: the column types are only known at run time. Condition
# lists are shared between the prints that carry the same one; a day holds a
# few dozen distinct lists over a million prints.
function _columns_to_trades(
    symbol,
    time_ns,
    recv_ns,
    price,
    size,
    exchange,
    conds,
    tape,
    id,
)
    lists = Dict{String,Vector{String}}()
    trades = Vector{Trade}(undef, length(time_ns))
    for i in eachindex(time_ns)
        key = _text(conds[i])
        list = get!(() -> isempty(key) ? String[] : String.(split(key, '|')), lists, key)
        trades[i] = Trade(
            String(symbol[i]),
            Int64(time_ns[i]),
            Int64(recv_ns[i]),
            Float64(price[i]),
            Float64(size[i]),
            _text(exchange[i]),
            list,
            _text(tape[i]),
            Int64(id[i]),
        )
    end
    return trades
end

const PROCESSED_FILE = r"^(\d{4}-\d{2}-\d{2})\.(csv|arrow)$"

# Beside a day file `<YYYY-MM-DD>.<ext>`: the file is known to hold an
# incomplete day (see `compact_raw`).
_marker_path(file::AbstractString) = file * ".incomplete.toml"

# Which of a day's two files was modified last, for the message that refuses
# the pair.
_newer_format(dir::AbstractString, d::Date) =
    mtime(joinpath(dir, "$d.arrow")) >= mtime(joinpath(dir, "$d.csv")) ? ".arrow" : ".csv"

# Names the temporary file of one write: unique to the process and the write,
# so two writers of one path never share it.
_partial_tag() =
    string(getpid(); base = 36) * string(rand(RandomDevice(), UInt32); base = 36)

function _write_marker(path::AbstractString, reason::AbstractString)
    tag = _partial_tag()
    tmp = "$(chopsuffix(path, ".toml")).$(tag).partial.toml"
    try
        _checked_open(tmp) do io
            println(
                io,
                "# The day's file under its canonical name is known to be incomplete.",
            )
            TOML.print(io, Dict("reason" => reason, "written" => ns_to_rfc3339(now_ns())))
        end
        Base.Filesystem.rename(tmp, path)
    finally
        rm(tmp; force = true)
    end
    return path
end

"""
    processed_files(processed_dir, symbol; from = nothing, to = nothing,
                    complete = false) -> Vector{String}

The per-day files of `symbol` in a processed tree
(`processed_dir/SYMBOL/YYYY-MM-DD.csv|.arrow`), in date order, optionally
restricted to `[from, to]`. Safesave backups (`_#N`) and partial files are not
listed: the base file of a day is the newest and the only one a reader should
open. Throws an `ArgumentError` when the symbol has no directory, and an
[`IntegrityError`](@ref) when a day is present both as `.csv` and as `.arrow`,
which would count its prints twice.

With `complete = true`, a file with the marker `<file>.incomplete.toml`
beside it, known to hold an incomplete day when it was compacted (see
[`compact_raw`](@ref)), is left out.

    replay_source(processed_files(cfg.processed_dir, "AAPL"; from = Date(2026, 5, 1)))
"""
function processed_files(
    processed_dir::AbstractString,
    symbol::AbstractString;
    from::Union{Nothing,Date} = nothing,
    to::Union{Nothing,Date} = nothing,
    complete::Bool = false,
)
    dir = joinpath(processed_dir, symbol)
    isdir(dir) || throw(ArgumentError("no processed data for $symbol under $processed_dir"))
    files = String[]
    previous = nothing
    for f in readdir(dir)               # sorted, so the two formats of a day are adjacent
        m = match(PROCESSED_FILE, f)
        m === nothing && continue
        d = Date(something(m[1]))
        d == previous && throw(
            IntegrityError(
                dir,
                "$dir holds $d as .arrow and as .csv; a day has one file, and a " *
                "reader of both would count its prints twice. Move one of them away " *
                "(the $(_newer_format(dir, d)) file is the newer)",
            ),
        )
        previous = d
        (from === nothing || d >= from) &&
            (to === nothing || d <= to) &&
            !(complete && isfile(_marker_path(joinpath(dir, f)))) &&
            push!(files, joinpath(dir, f))
    end
    return files
end

"""
    SPILL_HEADROOM

Default multiple of the input size that the spill filesystem must have free
before [`compact_raw`](@ref) will stream to it (`spill_headroom`).

The spill pass trades memory for scratch space, writing every input line back
out once. `tempdir()` is the wrong home for that: on systemd distributions
`/tmp` is a tmpfs sized at half of RAM, so spilling there writes the copy into
RAM and, on an input larger than that, exhausts memory. The default scratch
location is therefore the directory holding `out_dir`, and the space is
verified before the first line is read.
"""
const SPILL_HEADROOM = 1.1

"""
    compact_raw(raw_paths, out_dir; format = :csv, dedup = true,
                mem_fraction = 0.5, tz = tz"America/New_York",
                max_live_heap_mb = nothing, scratch_dir = nothing,
                footprint_factor = 4.0, spill_headroom = SPILL_HEADROOM,
                max_open_spill_files = 256, compression = :none,
                incomplete = false) -> Vector{String}

Compact raw NDJSON files into per-symbol, per-trading-day analysis files
(`out_dir/SYMBOL/YYYY-MM-DD.csv|.arrow`), sorted by `time_ns`. An existing
output is never destroyed: the new file takes the canonical name and the one
it displaces is kept as a numbered backup `YYYY-MM-DD_#N.csv|.arrow`
(safesave semantics, see `_safesave`). A day already on disk in the other
format is superseded: that file moves to its own format's backups, so the day
keeps one file. Returns the list of files written.

A day file is written whole or not at all: when the disk cannot take it, the
call throws [`ResourceError`](@ref) and the day keeps the file it had.

A day file known to hold an incomplete day gets the marker
`<file>.incomplete.toml` beside it (`YYYY-MM-DD.csv.incomplete.toml`, keys
`reason` and `written`), written before the file. A compaction that writes the
file with nothing known against it removes the marker, so the marker describes
the latest write. A day is known to be incomplete when one of the prints
written for it comes from a raw part whose session has not completed
(`running`, `interrupted`, `failed`, `aborted`, a sidecar without a status or
one that cannot be read), or read a vendor file that ends early
(`source.truncated`) or a capture with sequence gaps (`source.gaps`). A
part's session is its sidecar `<id>.meta.toml` in the part's directory, the
longest id that prefixes the part's name. With `incomplete = true` every day
is marked. The marks are taken from the same read that groups the prints, so
a print appended in between is never written unmarked. Parts without a
sidecar give no grounds to mark anything.

Every day of such a session is marked, including a day the session had
finished and a day that another, whole source also covers: the sidecar
records how a session ended, not which of its days were whole. An unmarked
day is not necessarily whole either, since a capture stopped by its deadline
or by a guard ends as `completed`. [`processed_files`](@ref) leaves marked
files out with `complete = true`; the canonical names and the default
listings are the same either way. Compactions of one day are expected one at
a time: a manual compaction does not take the data tree's lock.

`dedup = true` drops exact duplicate prints (reconnection double-delivery,
overlapping backfill/live captures, rows a vendor file repeats) via
[`deduplicate_trades`](@ref), logging the count for each symbol and day that
had any. Small inputs are compacted in memory; when the estimated footprint
exceeds `mem_fraction` of currently free RAM the input is instead streamed
line by line into per-(symbol, day) spill files and each group is compacted
independently, so memory stays bounded by the largest single group.
`max_live_heap_mb` is the heap ceiling of the spill pass, checked on each
group once it is loaded and before it is sorted and written
([`check_live_heap`](@ref)). The in-memory path is bounded by `mem_fraction`
alone: a backfill compacts one (symbol, day) at a time, and a single group
gains nothing from spilling.

The spill pass writes a verbatim copy of the input, so it needs scratch space
of the input's own size; a group's copy is removed once the group is loaded,
before its day file is written. `scratch_dir` places the copy; the default is
the directory containing `out_dir`, not `tempdir()` (see
[`SPILL_HEADROOM`](@ref)). The free space is checked up front and compaction
refuses to start without it ([`ResourceError`](@ref)).

`footprint_factor` is the estimated in-memory size of the parsed input per
input byte, `spill_headroom` the scratch space required as a multiple of the
input size, and `max_open_spill_files` the number of spill files held open at
once: further groups are served by closing the least recently written file and
reopening it in append mode, so the pass works within the process's
file-descriptor limit however many symbol-days the input spans. Each open
file holds up to 64 KiB of lines not yet written. The pipeline takes all of
them from `[limits]`.

Arrow output stores the `symbol`, `exchange`, `conditions` and `tape` columns
dictionary-encoded, which leaves the read cost unchanged and takes a liquid US
equity day from 65 to 44 bytes per print. `compression` (`:zstd` or `:lz4`,
Arrow only; `:none` by default) also compresses the record batches, to 8 bytes
per print with `:zstd` on the same day, at the price of memory-mapped reads: an
uncompressed file is mapped and touched lazily, a compressed one is decompressed
on load (64 ms against under 1 ms for that day).
"""
function compact_raw(
    raw_paths::AbstractVector{<:AbstractString},
    out_dir::AbstractString;
    incomplete::Bool = false,
    tz::TimeZone = tz"America/New_York",
    kw...,
)
    return _compact_raw(
        raw_paths,
        out_dir;
        tz,
        incomplete = incomplete ? _caller_marked : _no_day,
        part_reasons = _part_reasons(raw_paths),
        kw...,
    ).files
end

_no_day(_, _) = nothing
_caller_marked(_, _) = "marked by the caller"

# For each raw part whose session has not completed, or read a vendor file
# that ends early or a capture with sequence gaps, the reason. A session is
# found by its sidecar, the longest sidecar id in the part's directory that
# prefixes the part's name. Sidecar ids are listed once per directory and
# each sidecar is read once.
function _part_reasons(raw_paths::AbstractVector{<:AbstractString})
    out = Dict{String,String}()
    ids = Dict{String,Vector{String}}()              # directory → sidecar ids
    reasons = Dict{String,Union{Nothing,String}}()   # sidecar → reason
    for p in raw_paths
        dir, name = splitdir(abspath(p))
        m = match(r"^(.*)_part\d+\.jsonl$", name)
        m === nothing && continue
        id =
            _longest_prefix(get!(() -> _listed_sidecar_ids(dir), ids, dir), something(m[1]))
        id === nothing && continue
        sidecar = joinpath(dir, "$(id).meta.toml")
        reason = get!(() -> _incomplete_reason(sidecar, id), reasons, sidecar)
        reason === nothing || (out[p] = reason)
    end
    return out
end

# A missing directory has no sidecar to consult, and the read that follows
# reports its part as it always has; one that exists but cannot be listed
# raises, rather than pass a running session's part off as unmarked.
_listed_sidecar_ids(dir::AbstractString) = isdir(dir) ? _sidecar_ids(dir) : String[]

# Why the session of `sidecar` leaves its days incomplete, or `nothing`.
function _incomplete_reason(sidecar::AbstractString, id::AbstractString)
    meta = try
        TOML.parsefile(sidecar)
    catch e
        e isa InterruptException && rethrow()
        return "session $id: sidecar unreadable"
    end
    s = get(meta, "session", nothing)
    s isa AbstractDict || return "session $id: sidecar without a session table"
    status = get(s, "status", nothing)
    status == "completed" ||
        return "session $id $(status === nothing ? "has no status" : "is $status")"
    src = get(s, "source", nothing)
    src isa AbstractDict || return nothing
    get(src, "truncated", false) === true &&
        return "session $id read a vendor file that ends early"
    gaps = get(src, "gaps", 0)
    gaps isa Integer &&
        gaps > 0 &&
        return "session $id read a capture with $gaps sequence gaps"
    return nothing
end

# The compaction proper. Returns the files written and the number of prints
# they hold, which is what a backfill records as stored: it differs from the
# number received by the duplicates dropped.
function _compact_raw(
    raw_paths::AbstractVector{<:AbstractString},
    out_dir::AbstractString;
    format::Symbol = :csv,
    dedup::Bool = true,
    mem_fraction::Real = 0.5,
    tz::TimeZone = tz"America/New_York",
    max_live_heap_mb::Union{Nothing,Real} = nothing,
    scratch_dir::Union{Nothing,AbstractString} = nothing,
    footprint_factor::Real = 4.0,
    spill_headroom::Real = SPILL_HEADROOM,
    max_open_spill_files::Integer = 256,
    compression::Symbol = :none,
    incomplete = _no_day,
    part_reasons::AbstractDict{<:AbstractString,<:AbstractString} = Dict{String,String}(),
)
    format in (:csv, :arrow) ||
        throw(ArgumentError("format must be :csv or :arrow, got $(repr(format))"))
    compression in (:none, :zstd, :lz4) || throw(
        ArgumentError("compression must be :none, :zstd or :lz4, got $(repr(compression))"),
    )
    (compression === :none || format === :arrow) ||
        throw(ArgumentError("compression applies to format = :arrow only"))
    0 < mem_fraction <= 1 ||
        throw(ArgumentError("mem_fraction must be in (0, 1], got $(mem_fraction)"))
    footprint_factor > 0 ||
        throw(ArgumentError("footprint_factor must be positive, got $(footprint_factor)"))
    spill_headroom >= 1 ||
        throw(ArgumentError("spill_headroom must be at least 1, got $(spill_headroom)"))
    max_open_spill_files >= 1 || throw(
        ArgumentError(
            "max_open_spill_files must be at least 1, got $(max_open_spill_files)",
        ),
    )
    bytes = sum(filesize, raw_paths; init = 0)
    est = footprint_factor * bytes          # parsed structs + DataFrame + sort scratch
    est > mem_fraction * Sys.free_memory() && return _compact_spill(
        raw_paths,
        out_dir;
        format,
        dedup,
        tz,
        max_live_heap_mb,
        scratch_dir,
        spill_headroom,
        max_open_spill_files,
        compression,
        incomplete,
        part_reasons,
    )
    groups = Dict{Tuple{String,Date},Vector{Trade}}()
    marks = Dict{Tuple{String,Date},String}()
    for p in raw_paths
        reason = get(part_reasons, p, nothing)
        for t in read_raw([p])
            key = (t.symbol, trading_date(t.time_ns; tz))
            push!(get!(() -> Trade[], groups, key), t)
            reason === nothing || get!(marks, key, reason)
        end
    end
    files = String[]
    rows = 0
    for k in sort!(collect(keys(groups)))
        trades = dedup ? _deduplicate_group(groups[k], k) : groups[k]
        push!(
            files,
            _write_group(
                trades,
                out_dir,
                k[1],
                k[2],
                format,
                compression;
                incomplete = something(
                    incomplete(k[1], k[2]),
                    get(marks, k, nothing),
                    Some(nothing),
                ),
            ),
        )
        rows += length(trades)
    end
    return (; files, rows)
end

# Duplicates are removed per (symbol, day): the key of a duplicate fixes both,
# so the result equals a global pass, and the log names the day they came from.
function _deduplicate_group(trades::Vector{Trade}, key::Tuple{String,Date})
    out = deduplicate_trades(trades)
    ndup = length(trades) - length(out)
    ndup > 0 && @info "dropped duplicate prints" symbol = key[1] day = key[2] count = ndup
    return out
end

"""
    compact_raw(cfg::Config, raw_paths; dedup = true, scratch_dir = nothing,
                incomplete = false) -> Vector{String}

Compact into `cfg.processed_dir` with everything else taken from the
configuration: format, the provider's calendar, the heap ceiling and the spill
thresholds of `[limits]`. This is the form the pipeline and the scripts use, so
a capture is never filed under a calendar other than its provider's. Days
known to be incomplete are marked as in the other form.
"""
function compact_raw(
    cfg::Config,
    raw_paths::AbstractVector{<:AbstractString};
    incomplete::Bool = false,
    kw...,
)
    return _compact_raw(
        cfg,
        raw_paths;
        incomplete = incomplete ? _caller_marked : _no_day,
        part_reasons = _part_reasons(raw_paths),
        kw...,
    ).files
end

# The pipeline's own compaction: a backfill and an import say themselves
# what they know of a day while their session runs, so no sidecar is
# consulted here.
_compact_raw(
    cfg::Config,
    raw_paths::AbstractVector{<:AbstractString};
    dedup::Bool = true,
    scratch_dir::Union{Nothing,AbstractString} = nothing,
    incomplete = _no_day,
    part_reasons::AbstractDict{<:AbstractString,<:AbstractString} = Dict{String,String}(),
) = _compact_raw(
    raw_paths,
    cfg.processed_dir;
    format = cfg.processed_format,
    compression = cfg.processed_compression,
    dedup,
    mem_fraction = cfg.compact_mem_fraction,
    tz = cfg.exchange_tz,
    max_live_heap_mb = cfg.max_live_heap_mb,
    scratch_dir,
    footprint_factor = cfg.compact_footprint_factor,
    spill_headroom = cfg.spill_headroom,
    max_open_spill_files = cfg.max_open_spill_files,
    incomplete,
    part_reasons,
)

# Where the spill copy goes. abspath(_, "..") rather than dirname: it
# normalizes a trailing separator, which dirname would otherwise read as
# "spill inside out_dir".
_spill_parent(out_dir::AbstractString, scratch_dir::Nothing) = abspath(out_dir, "..")
_spill_parent(::AbstractString, scratch_dir::AbstractString) = abspath(scratch_dir)

# Refuse to start a spill the scratch filesystem cannot hold. `free` is passed
# in rather than queried here so the refusal is testable without a full disk.
function _ensure_spill_space(
    parent::AbstractString,
    bytes::Real,
    free::Real;
    headroom::Real = SPILL_HEADROOM,
)
    gib(x) = round(x / 2^30; digits = 2)
    free < headroom * bytes && throw(
        ResourceError(
            :scratch,
            "spill compaction of $(gib(bytes)) GiB needs $(gib(headroom * bytes)) " *
            "GiB of scratch space, but $(parent) has only $(gib(free)) GiB free; " *
            "pass scratch_dir to place it on another filesystem",
        ),
    )
    return nothing
end

# Open spill files, bounded. A (symbol, day) group's file is opened in append
# mode on demand; when the pool is full the least recently written handle is
# closed, and reopened later if its group recurs. `seen` remembers every group
# ever written so the second pass can find its file. The files are written
# through `_CheckedWriter`: a scratch filesystem that cannot take a line throws
# `ResourceError(:scratch, ...)`, where the second pass would otherwise read a
# copy with lines missing.
mutable struct SpillPool
    dir::String
    capacity::Int
    handles::Dict{Tuple{String,Date},_CheckedWriter{IOStream}}
    last_use::Dict{Tuple{String,Date},Int}
    seen::Set{Tuple{String,Date}}
    clock::Int
end

SpillPool(dir::AbstractString, capacity::Integer) = SpillPool(
    String(dir),
    Int(capacity),
    Dict{Tuple{String,Date},_CheckedWriter{IOStream}}(),
    Dict{Tuple{String,Date},Int}(),
    Set{Tuple{String,Date}}(),
    0,
)

_spill_path(pool::SpillPool, key::Tuple{String,Date}) =
    joinpath(pool.dir, "$(key[1])_$(key[2]).jsonl")

function _spill_handle!(pool::SpillPool, key::Tuple{String,Date})
    pool.clock += 1
    pool.last_use[key] = pool.clock
    io = get(pool.handles, key, nothing)
    io === nothing || return io
    if length(pool.handles) >= pool.capacity
        victim = argmin(k -> pool.last_use[k], keys(pool.handles))
        close(pop!(pool.handles, victim))
    end
    push!(pool.seen, key)
    path = _spill_path(pool, key)
    return pool.handles[key] = _CheckedWriter(
        _open_checked(path, "a"; resource = :scratch),
        path;
        resource = :scratch,
    )
end

function _close_all!(pool::SpillPool)
    foreach(close, values(pool.handles))
    empty!(pool.handles)
    return nothing
end

# Bounded-memory compaction: route each raw line to a per-(symbol, day)
# spill file in one streaming pass, then compact every group independently.
function _compact_spill(
    raw_paths::AbstractVector{<:AbstractString},
    out_dir::AbstractString;
    format::Symbol,
    dedup::Bool,
    tz::TimeZone,
    max_live_heap_mb::Union{Nothing,Real},
    scratch_dir::Union{Nothing,AbstractString},
    spill_headroom::Real,
    max_open_spill_files::Integer,
    compression::Symbol,
    incomplete,
    part_reasons::AbstractDict{<:AbstractString,<:AbstractString},
)
    bytes = sum(filesize, raw_paths; init = 0)
    mkpath(out_dir)
    parent = _spill_parent(out_dir, scratch_dir)
    mkpath(parent)
    _ensure_spill_space(
        parent,
        bytes,
        Base.diskstat(parent).available;
        headroom = spill_headroom,
    )
    @info "input over memory budget; spill compaction" mib = round(bytes / 2^20; digits = 1) scratch =
        parent
    written = String[]
    # The count is the closure's value: a variable reassigned inside it would
    # be boxed.
    marks = Dict{Tuple{String,Date},String}()
    rows = mktempdir(parent; prefix = "compact_spill_") do spill
        pool = SpillPool(spill, max_open_spill_files)
        n_corrupt = 0
        try
            for p in raw_paths
                reason = get(part_reasons, p, nothing)
                for line in eachline(p)
                    isempty(strip(line)) && continue
                    t = try
                        json_to_trade(line)
                    catch e
                        e isa InterruptException && rethrow()
                        n_corrupt += 1
                        continue
                    end
                    key = (t.symbol, trading_date(t.time_ns; tz))
                    println(_spill_handle!(pool, key), line)
                    reason === nothing || get!(marks, key, reason)
                end
            end
        finally
            _close_all!(pool)
        end
        n_corrupt > 0 && @warn "skipped corrupt lines" count = n_corrupt
        n = 0
        for key in sort!(collect(pool.seen))
            sym, date = key
            spill_file = _spill_path(pool, key)
            trades = read_raw(spill_file)
            # The group is in memory: its scratch copy goes before its day file
            # is written, so the two together stay within the input's size (but
            # for the fixed few kilobytes of an Arrow file, on a group of a few
            # prints).
            rm(spill_file)
            dedup && (trades = _deduplicate_group(trades, key))
            max_live_heap_mb === nothing ||
                check_live_heap(max_live_heap_mb; context = "compaction $sym $date")
            push!(
                written,
                _write_group(
                    trades,
                    out_dir,
                    sym,
                    date,
                    format,
                    compression;
                    incomplete = something(
                        incomplete(sym, date),
                        get(marks, key, nothing),
                        Some(nothing),
                    ),
                ),
            )
            n += length(trades)
        end
        n
    end
    return (; files = written, rows)
end

# First free backup name for `path`: "<base>_#1<ext>", "<base>_#2<ext>", …
function _backup_path(path::AbstractString)
    base, ext = splitext(path)
    n = 1
    while ispath("$(base)_#$(n)$(ext)")
        n += 1
    end
    return "$(base)_#$(n)$(ext)"
end

"""
    _safesave(write_fn, path) -> String

Write a file through `write_fn(tmp_path)` so that `path` always holds the
newest complete result and nothing already there is lost.

The content goes to `<base>.<tag>.partial<ext>` in the same directory first,
`tag` unique to the write, so two writers of one path never share a temporary
file (the extension is kept last because writers such as `FileIO.save` infer
the format from it). If `path` already holds the same bytes, the partial file
is dropped and nothing else changes. Otherwise an existing `path` is
preserved as the first free `<base>_#N<ext>`, `N` from 1 (a hard link where
the filesystem allows one, a copy otherwise), and the partial file is renamed
onto `path`. The rename replaces atomically on one filesystem, so once `path`
exists it holds a complete file at every instant, the previous one or the new
one. Backups are numbered in order of displacement: `_#1` is the oldest.

If `write_fn` throws, or a later step does, the partial file is removed,
`path` is left as it was and the exception propagates. Two writers of one
path are not serialized. Every file `path` holds is complete and each
displaced file gets a backup slot of its own (a hard link claims the name or
fails), but of two overlapping writes the earlier result can end up under no
name.
On a filesystem without hard links the backup is a copy into a name created
exclusively, which keeps the slots apart; a crash during that copy leaves the
backup incomplete, never `path`. A write killed before its rename leaves its
partial file, which no reader reads and which may be deleted.

These are the semantics of DrWatson's `safesave` (newest data canonical,
prior results kept as numbered backups) without the dependency.
"""
function _safesave(write_fn, path::AbstractString)
    base, ext = splitext(path)
    tag = _partial_tag()
    partial = "$(base).$(tag).partial$(ext)"
    try
        write_fn(partial)
        if isfile(path) && _same_bytes(partial, path)
            rm(partial; force = true)
            return String(path)
        end
        ispath(path) && _backup!(path)
        Base.Filesystem.rename(partial, path)
    catch
        rm(partial; force = true)
        rethrow()
    end
    return String(path)
end

# Whether two files hold the same bytes, compared in blocks.
function _same_bytes(a::AbstractString, b::AbstractString)
    filesize(a) == filesize(b) || return false
    open(a) do ia
        open(b) do ib
            while !eof(ia)
                read(ia, 1 << 20) == read(ib, 1 << 20) || return false
            end
            return eof(ib)        # `b` may have been replaced since its size was read
        end
    end
end

# Copy `src` into `dst`, created here: `false`, and nothing written, when
# `dst` exists.
function _copy_exclusive(src::AbstractString, dst::AbstractString)
    flags =
        Base.Filesystem.JL_O_WRONLY | Base.Filesystem.JL_O_CREAT | Base.Filesystem.JL_O_EXCL
    out = try
        Base.Filesystem.open(dst, flags, 0o644)
    catch e
        e isa Base.IOError && e.code == Base.UV_EEXIST && return false
        rethrow()
    end
    done = false
    try
        copied = 0
        open(src) do io
            while !eof(io)
                copied += write(out, read(io, 1 << 20))
            end
        end
        # Off the I/O thread a short write (a full disk) reports no error.
        filesize(out) == copied || throw(
            IntegrityError(dst, "backup copy holds $(filesize(out)) of $copied bytes"),
        )
        close(out)
        done = true
    finally
        # A failed copy, or a close that reports a deferred write error, gives
        # the slot up: no incomplete backup holds it.
        if !done
            try
                isopen(out) && close(out)
            finally
                rm(dst; force = true)
            end
        end
    end
    return true
end

# Preserve `path` under the first free `_#N` and return that name. The hard
# link claims its slot atomically, failing when the name exists, so a writer
# that loses a slot to another takes the next one. A filesystem that refuses
# links (FAT, several network mounts) gets a copy into a name it creates
# exclusively, which claims the slot the same way. `link` is a test seam.
function _backup!(path::AbstractString; link = hardlink)
    for _ in 1:10_000
        dst = _backup_path(path)
        try
            link(path, dst)
        catch e
            e isa Base.IOError || rethrow()
            ispath(dst) && continue                 # taken meanwhile
            _copy_exclusive(path, dst) || continue
        end
        return dst
    end
    throw(IntegrityError(path, "no free backup name for $path after 10 000 attempts"))
end
