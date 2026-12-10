using Test
# AllocCheck builds on GPUCompiler, whose LLVM bindings trail each new Julia
# release; the CI pre-release leg therefore runs without it. Any other
# environment missing it is a broken test setup.
const ALLOCCHECK_AVAILABLE = Base.find_package("AllocCheck") !== nothing
if ALLOCCHECK_AVAILABLE
    using AllocCheck
elseif isempty(VERSION.prerelease)
    error(
        "AllocCheck is missing from the test environment; only a Julia pre-release runs without it",
    )
end
using Aqua
using ExplicitImports
using JET
# JET follows the compiler and loads as empty stubs on Julia versions it does
# not support yet. The pre-release leg then skips its analyses; on a release
# they run regardless, so an unsupported JET fails instead of passing silently.
const JET_ENABLED = JET.JET_AVAILABLE || isempty(VERSION.prerelease)
using OnlineStats: OnlineStats
using Dates
using TimeZones
using CSV
using DataFrames
using TOML
using Random: Xoshiro
using Base64: base64encode
using CRC32c: crc32c
using CodecZlib: GzipCompressorStream
using MbedTLS: MbedTLS
using OpenSSL: OpenSSL
using MarketTickStreamer
using MarketTickStreamer:
    RawSink,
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

include("mock_alpaca.jl")
include("mock_binance.jl")
include("vendor_bytes.jl")

# Ports unlikely to collide; the next free one within 200 of `start`.
function freeport(start)
    last = min(start + 200, 65535)
    for p in start:last
        try
            s = HTTP.Sockets.listen(HTTP.Sockets.ip"127.0.0.1", p)
            close(s)
            return p
        catch e
            e isa Base.IOError || rethrow()
        end
    end
    error("no free port in $start:$last")
end

# A self-signed certificate for 127.0.0.1, valid for a day, as the server
# configuration of a TLS mock. Clients are told not to verify it through
# `JULIA_SSL_NO_VERIFY_HOSTS`.
function self_signed_sslconfig(dir)
    key = OpenSSL.EvpPKey(OpenSSL.rsa_generate_key())
    cert = OpenSSL.X509Certificate()
    name = OpenSSL.X509Name()
    OpenSSL.add_entry(name, "CN", "127.0.0.1")
    cert.subject_name = name
    cert.issuer_name = name
    Dates.adjust(cert.time_not_before, Second(0))
    Dates.adjust(cert.time_not_after, Day(1))
    cert.public_key = key
    OpenSSL.sign_certificate(cert, key)
    certfile, keyfile = joinpath(dir, "cert.pem"), joinpath(dir, "key.pem")
    write(certfile, sprint(write, cert))
    write(keyfile, sprint(write, key))
    return MbedTLS.SSLConfig(certfile, keyfile)
end

# The TLS stacks an HTTP.jl client can use; `with_tls` runs `f` on one of
# them, with certificate verification off for the local mocks.
const TLS_STACKS = (OpenSSL.SSLStream, MbedTLS.SSLContext)
function with_tls(f, tls)
    default_tls = HTTP.SOCKET_TYPE_TLS[]
    HTTP.SOCKET_TYPE_TLS[] = tls
    try
        withenv(f, "JULIA_SSL_NO_VERIFY_HOSTS" => "127.0.0.1")
    finally
        HTTP.SOCKET_TYPE_TLS[] = default_tls
    end
end

# A session with no producer, for calling the connection functions directly.
bare_session() = LiveSession(
    Channel{Trade}(10),
    Threads.Atomic{Bool}(false),
    Ref{Any}(nothing),
    Ref((; ticks = 0, frames = 0, reconnects = 0)),
)

sample_trade(i; sym = "AAPL") = Trade(
    sym,
    1_753_886_600_000_000_000 + i * 1_000_000,
    1_753_886_600_100_000_000 + i * 1_000_000,
    100.0 + i,
    10.0 * i,
    "V",
    ["@", "I"],
    "C",
    i,
)

# The soft file-size limit of the process stands in for a disk that cannot take
# a file: with SIGXFSZ ignored, a write past `bytes` stores what fits and fails
# with EFBIG. `f(lift)` runs under the limit, `lift()` raises it again inside
# `f`, and the limit and the signal's handler found are restored afterwards.
# The limit holds for every file the process writes meanwhile, on every
# thread, its redirected output included: `f` must log nothing. The number of
# the resource and of the signal and the layout of the limit (two 64-bit
# words) are those of Linux on x86-64 and AArch64; elsewhere the cases that
# need the limit are skipped.
const FILE_SIZE_LIMIT_AVAILABLE =
    Sys.islinux() && Sys.WORD_SIZE == 64 && Sys.ARCH in (:x86_64, :aarch64)
function with_file_size_limit(f, bytes::Integer)
    rlimit_fsize, sigxfsz, sig_ign = Cint(1), Cint(25), Ptr{Cvoid}(1)
    found = Ref{NTuple{2,UInt64}}((0, 0))
    ccall(:getrlimit, Cint, (Cint, Ptr{Cvoid}), rlimit_fsize, found) == 0 ||
        error("getrlimit failed")
    handler = ccall(:signal, Ptr{Cvoid}, (Cint, Ptr{Cvoid}), sigxfsz, sig_ign)
    function set(soft)
        limit = Ref{NTuple{2,UInt64}}((UInt64(soft), found[][2]))
        ccall(:setrlimit, Cint, (Cint, Ptr{Cvoid}), rlimit_fsize, limit) == 0 ||
            error("setrlimit failed")
        return nothing
    end
    set(bytes)
    try
        return f(() -> set(found[][1]))
    finally
        set(found[][1])
        ccall(:signal, Ptr{Cvoid}, (Cint, Ptr{Cvoid}), sigxfsz, handler)
    end
end

# Send the process the interrupt signal and keep the calling task running for
# a while: the signal finds the task where it is.
function signal_and_stay_busy()
    ccall(:kill, Cint, (Cint, Cint), getpid(), Base.SIGINT)
    t = time()
    while time() - t < 0.3
        sum(rand(16))                   # allocates: the thread passes safepoints
    end
    return nothing
end

# A stream that meets its first write with an interrupt and stores every
# other: with `signal = true` the interrupt is the process's own signal, sent
# as the write begins; otherwise it is thrown by the write, which stores
# nothing.
mutable struct InterruptingStream <: IO
    taken::Vector{UInt8}
    armed::Bool
    signal::Bool
    open::Bool
end
InterruptingStream(; signal::Bool) = InterruptingStream(UInt8[], true, signal, true)
function Base.unsafe_write(s::InterruptingStream, p::Ptr{UInt8}, n::UInt)
    if s.armed
        s.armed = false
        s.signal ? signal_and_stay_busy() : throw(InterruptException())
    end
    append!(s.taken, unsafe_wrap(Vector{UInt8}, p, n))
    return Int(n)
end
Base.flush(::InterruptingStream) = nothing
Base.close(s::InterruptingStream) = (s.open = false; nothing)
Base.isopen(s::InterruptingStream) = s.open

# A stream that stores `room` bytes and no more, as a file on a full disk does
# for a block above the buffer of an `IOStream`: the count comes back short and
# nothing is thrown.
mutable struct ShortStream <: IO
    taken::Vector{UInt8}
    room::Int
    flushes::Int
    open::Bool
    close_errno::Int        # what its close fails with; 0: it does not fail
end
ShortStream(room::Integer = typemax(Int); close_errno::Integer = 0) =
    ShortStream(UInt8[], room, 0, true, close_errno)
function Base.unsafe_write(s::ShortStream, p::Ptr{UInt8}, n::UInt)
    k = min(Int(n), s.room - length(s.taken))
    append!(s.taken, unsafe_wrap(Vector{UInt8}, p, k))
    return k
end
Base.flush(s::ShortStream) = (s.flushes += 1; nothing)
function Base.close(s::ShortStream)
    s.open = false
    s.close_errno == 0 || throw(SystemError("close", s.close_errno))
    return nothing
end
Base.isopen(s::ShortStream) = s.open

# A batch that calls `at_index` when the sink reads print `index`.
struct SignalingBatch{F} <: AbstractVector{Trade}
    trades::Vector{Trade}
    index::Int
    at_index::F
end
Base.size(b::SignalingBatch) = size(b.trades)
Base.getindex(b::SignalingBatch, i::Int) = (i == b.index && b.at_index(); b.trades[i])

# A logger whose every message throws, as a log file on a full disk would.
struct ThrowingLogger <: Base.CoreLogging.AbstractLogger end
Base.CoreLogging.min_enabled_level(::ThrowingLogger) = Base.CoreLogging.Debug
Base.CoreLogging.shouldlog(::ThrowingLogger, args...) = true
Base.CoreLogging.catch_exceptions(::ThrowingLogger) = false
Base.CoreLogging.handle_message(::ThrowingLogger, args...; kwargs...) = error("disk full")

# A logger that throws an interrupt at its first message and records the text
# of every message after it, as an interrupt landing in a log call would.
struct InterruptOnceLogger <: Base.CoreLogging.AbstractLogger
    armed::Base.RefValue{Bool}
    messages::Vector{String}
end
InterruptOnceLogger() = InterruptOnceLogger(Ref(true), String[])
Base.CoreLogging.min_enabled_level(::InterruptOnceLogger) = Base.CoreLogging.Debug
Base.CoreLogging.shouldlog(::InterruptOnceLogger, args...) = true
Base.CoreLogging.catch_exceptions(::InterruptOnceLogger) = false
function Base.CoreLogging.handle_message(
    l::InterruptOnceLogger,
    level,
    message,
    args...;
    kwargs...,
)
    if l.armed[]
        l.armed[] = false
        throw(InterruptException())
    end
    push!(l.messages, string(message))
    return nothing
end

# Example scripts are loaded into fresh modules at run time, so their bindings
# live in a newer world than this file's: both the lookup and the call go
# through `invokelatest`, or Julia 1.12 warns about the binding access.
example_call(mod::Module, name::Symbol, args...; kw...) =
    Base.invokelatest(Base.invokelatest(getglobal, mod, name), args...; kw...)

# One file per subsystem. `Pkg.test(; test_args = ["live", "vendor"])` runs
# only the files named; with no arguments every file runs, followed by the
# extensions.
const TEST_FILES = [
    "qa",
    "schema",
    "config",
    "storage",
    "sources",
    "quality",
    "analysis",
    "examples",
    "sessions",
    "live",
    "providers",
    "vendor",
    "extensions",
]
const SELECTED = isempty(ARGS) ? TEST_FILES : ARGS
for name in SELECTED
    name in TEST_FILES || throw(ArgumentError("no test file $name; one of $TEST_FILES"))
end

@testset "MarketTickStreamer" begin
    for name in SELECTED
        name == "extensions" || include("$name.jl")
    end
end

# The extensions load with their trigger packages, after everything above has
# run without them, which is the state a consumer without plotting is in.
"extensions" in SELECTED && include("extensions.jl")
