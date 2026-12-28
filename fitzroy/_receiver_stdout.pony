use files = "files"

use @dup[I32](fd: I32) if posix

// StdStream cannot report failed writes. Pipes do not support fsync.
class _ReceiverStdout
  let _fd: _OwnedFD
  embed _out: _FileImageOutput
  let _role: String

  new create(
    fd: _OwnedFD,
    writer: (_RawWriter | None) = None,
    role: String = "receiver")
  =>
    _fd = fd
    _role = role
    let caps = recover val files.FileCaps .> set(files.FileWrite) end
    _out = _FileImageOutput(fd, caps, writer)

  fun ref write(parts: Array[ByteSeq] val): (String | None) =>
    if (not _out.writev(parts)) or (_out.flush() isnt None) then
      _role + " / stdout / write failed"
    end

  fun ref finish(problem: (String | None)): (String | None) =>
    let ok = _fd.close_checked()
    _out.dispose()
    if (problem is None) and (not ok) then
      _role + " / stdout / close failed"
    else problem
    end

primitive _CommandStdout
  fun apply(auth: AmbientAuth, role: String = "receiver")
    : _ReceiverStdout iso^ ?
  =>
    ifdef posix then
      let fd = @dup(I32(1))
      if fd < 0 then error end
      recover iso _ReceiverStdout(_OwnedFD._create(fd) where role = role) end
    else error
    end
