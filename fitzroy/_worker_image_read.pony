class _WorkerImageRead
  let restore: _CommittedRestore
  let _fd: _OwnedFD

  new _create(restore': _CommittedRestore, fd: _OwnedFD) =>
    restore = restore'
    _fd = fd

  fun ref close(io: _LedgerIO): (String | None) =>
    _ReadCurrent.close(_fd, io)

primitive _ReadCurrent
  fun apply(
    d: _OutputDirectory,
    spec: _CommittedSpec,
    saved: _WorkerEpoch,
    max_entries: USize,
    max_bytes: USize)
    : (_WorkerImageRead | String)
  =>
    if d.io.fail("recover-open") then
      return "checkpoint / storage / open current failed"
    end
    let fd =
      match \exhaustive\ _StorageUtil.open_regular_readonly(
        d.dir, d.fd, _OutputNames.current())
      | let err: String => return err
      | let file: _OwnedFD => file
      end
    d.io.after("recover-open")
    match \exhaustive\ _CommittedImage.restore(
      spec, saved, d.io.worker_input(fd), max_entries, max_bytes)
    | let restore: _CommittedRestore => _WorkerImageRead._create(restore, fd)
    | let err: String =>
      match close(fd, d.io)
      | let failed: String => failed
      else err
      end
    end

  fun close(fd: _OwnedFD, io: _LedgerIO): (String | None) =>
    if (not fd.close_checked()) or io.fail("recover-close") then
      return "checkpoint / storage / close current failed"
    end
    io.after("recover-close")
    None
