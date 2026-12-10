# Writes that reach their file or fail. Base reports a file that cannot grow in
# ways a caller has to look for: `write` to an `IOStream` returns a short count
# without an error for a block above the stream's 32 KiB buffer, and holds a
# smaller one back for a `flush` that throws and drops it; a flush that a later
# `write` makes on its own drops it without an error. The helpers here turn
# each into a `ResourceError`. The downloader writes through the first three;
# the raw sink, the spill files of a compaction, the day files, the sidecars and
# the markers write through `_CheckedWriter`.

# The errors of a write that mean the file cannot grow: the device is full,
# the file would pass a size limit, a quota is spent.
const DISK_FULL_ERRNO = (Libc.ENOSPC, Libc.EFBIG, Libc.EDQUOT)
_disk_full(e) = e isa SystemError && e.errnum in DISK_FULL_ERRNO

# `write` then `flush`: the bytes reach the file before the guard's lock is
# released. An `IOStream` holds up to 32 KiB of small writes back, and its close
# would write them after a stop. A write the disk cannot take throws
# `ResourceError`. Base reports one in two ways: `flush` throws for a block
# that fit the stream's buffer, and `write` returns a short count with no error
# for a larger one. Unchecked, a short count left the bytes out of a file that
# later blocks still extended. `resource` is what the `ResourceError` names:
# `:disk`, or `:scratch` for the scratch copy of a spill compaction.
function _write_through(io::IO, data; resource::Symbol = :disk)
    n = try
        m = write(io, data)
        flush(io)
        m
    catch e
        _disk_full(e) || rethrow()
        throw(
            ResourceError(
                resource,
                "write to $(sprint(show, io)) failed: $(Libc.strerror(e.errnum))",
            ),
        )
    end
    n == sizeof(data) || throw(
        ResourceError(
            resource,
            "only $n of $(sizeof(data)) bytes written to $(sprint(show, io)): " *
            "the disk is full, the file has reached a size limit or a quota, " *
            "or the device fails",
        ),
    )
    return n
end

# `open(path, mode)`. A failure that means the file cannot be made or grow (no
# free inode, a quota) throws `ResourceError`, as a write the disk cannot take
# does (`_write_through`): raised in a request's handler, the `SystemError`
# would be retried as a transport failure. `opener` stands in for `open` in a
# test, which cannot run a filesystem out of inodes.
function _open_checked(
    path::AbstractString,
    mode::AbstractString,
    opener = open;
    resource::Symbol = :disk,
)
    try
        return opener(path, mode)
    catch e
        _disk_full(e) || rethrow()
        throw(ResourceError(resource, "cannot open $path: $(Libc.strerror(e.errnum))"))
    end
end

# `close(io)` for the file at `path`, a failure that means a full disk thrown as
# `ResourceError`.
function _close_checked(io, path::AbstractString; resource::Symbol = :disk)
    try
        close(io)
    catch e
        _disk_full(e) || rethrow()
        throw(ResourceError(resource, "cannot close $path: $(Libc.strerror(e.errnum))"))
    end
    return nothing
end

# Bytes a `_CheckedWriter` collects before it hands them to its file.
const CHECKED_BLOCK_BYTES = 1 << 16

# A file open for writing, as an `IO` that loses nothing without saying so. What
# is written to it collects in `pending` and goes to the file in blocks, each
# through `_write_through`: the stream of the file never holds bytes of its own
# between two hand-overs, so it has nothing to drop, and a block the file cannot
# take throws `ResourceError(resource, ...)`. A block is handed over once
# `block` bytes are pending, on `flush` and on `close`; a single write of
# `block` bytes or more goes to the file as it is, after what was pending. A
# hand-over that fails leaves its bytes out of `pending`: the file then holds
# the part of them that fit, and whoever catches the error decides what becomes
# of the file. An interrupt signal does not part the taking of a block from its
# write (`_hand_over!`). One task writes to it at a time.
struct _CheckedWriter{T<:IO} <: IO
    io::T
    path::String
    pending::IOBuffer
    block::Int
    resource::Symbol
end

function _CheckedWriter(
    io::IO,
    path::AbstractString;
    block::Integer = CHECKED_BLOCK_BYTES,
    resource::Symbol = :disk,
)
    block < 1 && throw(ArgumentError("block must be >= 1, got $block"))
    return _CheckedWriter(io, String(path), IOBuffer(), Int(block), resource)
end

# What is pending, written to the file as one block. The block is taken and
# written with the interrupt signal held back (`disable_sigint`; a write and a
# flush do not switch tasks): a signal between the two would leave the block
# in neither place, and a close that an interrupt ended is repeated on the
# strength of what is still pending. The signal is thrown once the write has
# ended. When that write failed, the interrupt is thrown in place of its
# `ResourceError`, as in `_lock_through_interrupts`, and the block is in
# neither place: a file that could not take its last block while an interrupt
# was held back is cut without that being reported. Julia's forced interrupt,
# which several signals in quick succession bring about, is not held back.
function _hand_over!(w::_CheckedWriter)
    position(w.pending) == 0 && return nothing
    disable_sigint() do
        _write_through(w.io, take!(w.pending); resource = w.resource)
    end
    return nothing
end

function Base.unsafe_write(w::_CheckedWriter, p::Ptr{UInt8}, n::UInt)
    if n >= w.block
        _hand_over!(w)
        _write_through(w.io, unsafe_wrap(Vector{UInt8}, p, n); resource = w.resource)
    else
        unsafe_write(w.pending, p, n)
        position(w.pending) >= w.block && _hand_over!(w)
    end
    return Int(n)
end

function Base.write(w::_CheckedWriter, b::UInt8)
    write(w.pending, b)
    position(w.pending) >= w.block && _hand_over!(w)
    return 1
end

function Base.flush(w::_CheckedWriter)
    _hand_over!(w)
    return nothing
end

Base.isopen(w::_CheckedWriter) = isopen(w.io)

# What is pending goes to the file, which is then closed. When the file cannot
# take it, the file is closed all the same and that failure is thrown; a close
# that itself reports a full disk throws `ResourceError`. An interrupt leaves
# the file open, with what is still pending in place: the close can be
# repeated, and the capture's shutdown does repeat it. A close after a close
# that returned does nothing.
function Base.close(w::_CheckedWriter)
    isopen(w.io) || return nothing
    try
        _hand_over!(w)
    catch e
        e isa InterruptException || _close_quietly(w.io)
        rethrow()
    end
    _close_checked(w.io, w.path; resource = w.resource)
    return nothing
end

# `close(io)` whose failure is dropped, an interrupt excepted: for a file whose
# content has already been given up.
function _close_quietly(io)
    try
        close(io)
    catch e
        e isa InterruptException && rethrow()
    end
    return nothing
end

# `f(w)` on `path` opened in `mode`, `w` a `_CheckedWriter`; the file is closed
# afterwards and `f`'s value returned. What `f` wrote has reached the file when
# this returns, and a file that could not take it has thrown `ResourceError`.
# When `f` fails, the file is closed without what was still pending and `f`'s
# failure is thrown. The file is closed whatever ends the call, an interrupt in
# the close included: nobody else holds the writer.
function _checked_open(
    f,
    path::AbstractString,
    mode::AbstractString = "w";
    block::Integer = CHECKED_BLOCK_BYTES,
    resource::Symbol = :disk,
)
    w = _CheckedWriter(_open_checked(path, mode; resource), path; block, resource)
    value = try
        f(w)
    catch
        _close_quietly(w.io)
        rethrow()
    end
    try
        close(w)
    catch
        _close_quietly(w.io)
        rethrow()
    end
    return value
end
