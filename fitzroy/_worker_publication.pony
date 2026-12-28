primitive _OpenPublication
  fun apply(
    d: _OutputDirectory,
    turn: _OutputTurn,
    vote: _OutputPrepared,
    pause: _DriverPause)
    : (_WorkerPublication | String)
  =>
    let io = d.io.scoped("publish-")
    let reason = "checkpoint / storage / create pending failed"
    if io.fail("create") then return reason end
    match \exhaustive\
      _StorageUtil.open_private_create(d.dir, d.fd, _OutputNames.pending())
    | let _: String => reason
    | let fd: _OwnedFD =>
      io.after("create")
      _WorkerPublication._create(d, io, fd, turn, vote, pause)
    end

// The worker owns this file before snapshot creation writes the header.
// Only recovery removes pending files left by an interrupted publication.
class _WorkerPublication
  let _dir: _OutputDirectory
  let _io: _LedgerIO
  let _fd: _OwnedFD
  embed _output: _FileImageOutput
  let turn: _OutputTurn
  let vote: _OutputPrepared
  let pause: _DriverPause
  var _snapshot: (_Snapshot | None) = None
  var _closed: Bool = false

  new _create(
    d: _OutputDirectory,
    io: _LedgerIO,
    fd: _OwnedFD,
    turn': _OutputTurn,
    vote': _OutputPrepared,
    pause': _DriverPause)
  =>
    _dir = d
    _io = io
    _fd = fd
    _output = _FileImageOutput(fd, d.dir.path.caps, io.attempt_writer(fd))
    turn = turn'
    vote = vote'
    pause = pause'

  fun ref start(
    spec: _CommittedSpec,
    decision: _WorkerDecision,
    driver: _Driver,
    max_entries: USize,
    max_bytes: USize)
    : (String | None)
  =>
    if _io.fail("write") then
      return "checkpoint / storage / write pending failed"
    end
    match \exhaustive\ _CommittedImage.snapshot(
      spec, decision, vote, driver, pause, _output, max_entries, max_bytes)
    | let err: String => err
    | let snapshot: _Snapshot =>
      _snapshot = snapshot
      _io.after("write")
    end

  fun ref step(): (_StepProgress | _StepDone | String) =>
    let snapshot =
      match _snapshot
      | let active: _Snapshot => active
      else return "checkpoint / storage / no snapshot"
      end
    match \exhaustive\ snapshot.step()
    | let err: String => err
    | _StepProgress =>
      _io.after("step")
      _StepProgress
    | _StepDone =>
      _snapshot = None
      match _publish()
      | let err: String => err
      else _StepDone
      end
    end

  fun ref _publish(): (String | None) =>
    if _io.fail("flush") or (_output.flush() isnt None) then
      return "checkpoint / storage / flush pending failed"
    end
    _io.after("flush")
    let caps = _dir.dir.path.caps
    let reason = "checkpoint / storage / sync pending failed"
    if _io.fail("sync") then return reason end
    match _StorageUtil.sync_fd(_fd, caps, reason)
    | let err: String => return err
    end
    _io.after("sync")
    match _close()
    | let err: String => return err
    end
    let names = _OutputNames
    if _io.fail("rename") or
      (_StorageUtil.rename_at(
        _dir.fd, caps, names.pending(), names.current()) isnt None)
    then
      return "checkpoint / storage / rename pending failed"
    end
    _io.after("rename")
    _StoreFiles.sync(_dir, "publish-confirm")

  fun ref _close(): (String | None) =>
    if _closed then return None end
    _closed = true
    if (not _fd.close_checked()) or _io.fail("close") then
      return "checkpoint / storage / close pending failed"
    end
    _io.after("close")

  fun ref abort(): (String | None) =>
    match _snapshot = None
    | let snapshot: _Snapshot => snapshot.abort()
    end
    _close()
