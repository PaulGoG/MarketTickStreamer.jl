# Writes that reach their file or fail. Base reports a file that cannot grow in
# ways a caller has to look for: `write` to an `IOStream` returns a short count
# without an error for a block above the stream's 32 KiB buffer, and holds a
# smaller one back for a `flush` that throws and drops it. The helpers here
# turn both into a `ResourceError`.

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
# later blocks still extended.
function _write_through(io::IO, data)
    n = try
        m = write(io, data)
        flush(io)
        m
    catch e
        _disk_full(e) || rethrow()
        throw(
            ResourceError(
                :disk,
                "write to $(sprint(show, io)) failed: $(Libc.strerror(e.errnum))",
            ),
        )
    end
    n == sizeof(data) || throw(
        ResourceError(
            :disk,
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
function _open_checked(path::AbstractString, mode::AbstractString, opener = open)
    try
        return opener(path, mode)
    catch e
        _disk_full(e) || rethrow()
        throw(ResourceError(:disk, "cannot open $path: $(Libc.strerror(e.errnum))"))
    end
end

# `close(io)` for the file at `path`, a failure that means a full disk thrown as
# `ResourceError`.
function _close_checked(io, path::AbstractString)
    try
        close(io)
    catch e
        _disk_full(e) || rethrow()
        throw(ResourceError(:disk, "cannot close $path: $(Libc.strerror(e.errnum))"))
    end
    return nothing
end
