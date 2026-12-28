type _PendingNames is (_OutputNames | _PairNames)

primitive _OpenPending
  fun apply[N: _PendingNames](d: _StoreDirectory[N], prefix: String)
    : (_PendingFile[N] | String)
  =>
    let io = d.io.scoped(prefix)
    let reason = "checkpoint / storage / create pending failed"
    if io.fail("create") then return reason end
    match \exhaustive\
      _StorageUtil.open_private_create(d.dir, d.fd, d.names.pending())
    | let _: String => reason
    | let fd: _OwnedFD =>
      io.after("create")
      _PendingFile[N]._create(d, io, fd)
    end

// Only recovery removes pending files left by interrupted publication.
class _PendingFile[N: _PendingNames]
  let _dir: _StoreDirectory[N]
  let _fd: _OwnedFD
  let io: _LedgerIO
  embed output: _FileImageOutput
  var _closed: Bool = false

  new _create(d: _StoreDirectory[N], io': _LedgerIO, fd: _OwnedFD) =>
    _dir = d
    _fd = fd
    io = io'
    output = _FileImageOutput(fd, d.dir.path.caps, io.attempt_writer(fd))

  fun ref publish(): (String | None) =>
    if io.fail("flush") or (output.flush() isnt None) then
      return "checkpoint / storage / flush pending failed"
    end
    io.after("flush")
    let caps = _dir.dir.path.caps
    let reason = "checkpoint / storage / sync pending failed"
    if io.fail("sync") then return reason end
    match _StorageUtil.sync_fd(_fd, caps, reason)
    | let err: String => return err
    end
    io.after("sync")
    match close()
    | let err: String => return err
    end
    let names = _dir.names
    if io.fail("rename") or
      (_StorageUtil.rename_at(
        _dir.fd, caps, names.pending(), names.destination()) isnt None)
    then
      return "checkpoint / storage / rename pending failed"
    end
    io.after("rename")
    _StoreFiles._sync(_dir, "confirm", io)

  fun ref close(): (String | None) =>
    if _closed then return None end
    _closed = true
    if (not _fd.close_checked()) or io.fail("close") then
      return "checkpoint / storage / close pending failed"
    end
    io.after("close")
