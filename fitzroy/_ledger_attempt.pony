primitive _BeginAttempt
  fun apply(
    d: _LedgerDirectory,
    state: _LedgerState,
    request: _LedgerRequest,
    quota: U64)
    : (_WritingLedger | _LiveFailure)
  =>
    match request.owner(state)
    | let err: _LedgerError => return err
    end
    // The last fence can resolve older work but leaves no recovery session.
    if state.fence == U64.max_value() then return _LedgerExhausted end
    match _Segment._check_head(state.binding, state.head)
    | let err: _SegmentError => return err
    end
    match \exhaustive\ _LedgerSuccessor(state.head)
    | None =>
      _Unreachable()
      return _LedgerExhausted
    | let cp: U64 if cp != request.cp_id => return _LedgerConflict
    | let _: U64 => None
    end
    let step: String = "receiver / begin / " + request.cp_id.string() + " / "
    let dest = _LedgerNames.committed(request.cp_id)
    match _CheckDestination(d, dest, "attempt-destination", step)
    | let err: String => return err
    end
    let name = _LedgerNames.attempt(request.session, request.cp_id)
    let opened =
      if d.io.fail("attempt-create") then "failed"
      else _StorageUtil.open_private_create(d.dir, d.fd, name)
      end
    let fd =
      match \exhaustive\ opened
      | let _: String => return step + "create failed"
      | let handle: _OwnedFD => handle
      end
    d.io.after("attempt-create")
    let file = _AttemptFile(d, fd, request)
    let writer =
      if d.io.fail("attempt-header") then _SegmentIOError
      else
        _Segment.writer(
          file.output, state.binding, request.session, state.head, quota)
      end
    match \exhaustive\ writer
    | let err: _SegmentError =>
      file.close()
      file.failure("header", err)
    | let stream: _SegmentWriter =>
      d.io.after("attempt-header")
      _WritingLedger._create(_ActiveAttempt(file, stream, state))
    end

class _AttemptFile
  let dir: _LedgerDirectory
  let request: _LedgerRequest
  embed output: _FileImageOutput
  let _fd: _OwnedFD

  new create(d: _LedgerDirectory, fd: _OwnedFD, k: _LedgerRequest) =>
    dir = d
    request = k
    _fd = fd
    output = _FileImageOutput(fd, d.dir.path.caps, d.io.attempt_writer(fd))

  fun failure(op: String, err: _SegmentError): _LiveFailure =>
    match err
    | _SegmentIOError | _LedgerClosed => _error(op)
    else err
    end

  fun _error(op: String): String =>
    "receiver / attempt / " + request.cp_id.string() + " / " + op + " failed"

  fun ref close(): Bool =>
    if _fd.fd() < 0 then return false end
    let ok = _fd.close_checked()
    dir.io.after("attempt-close")
    ok

  fun ref seal(): (String | None) =>
    let io = dir.io
    if io.fail("attempt-flush") or (output.flush() isnt None) then
      return _error("flush")
    end
    io.after("attempt-flush")
    let failure' = _error("sync")
    let result =
      if io.fail("attempt-sync") then failure'
      else _StorageUtil.sync_fd(_fd, dir.dir.path.caps, failure')
      end
    match result
    | let err: String => return err
    end
    io.after("attempt-sync")
    if (not close()) or io.fail("attempt-close") then return _error("close") end
    // A published preparation must have a durable name as well as bytes.
    match _LedgerManifestIO.sync(dir, "attempt-publish")
    | let _: String => _error("directory sync")
    end

class _ActiveAttempt
  let _file: _AttemptFile
  let _stream: _SegmentWriter
  let _state: _LedgerState

  new create(file: _AttemptFile, stream: _SegmentWriter, state: _LedgerState) =>
    _file = file
    _stream = stream
    _state = state

  fun _check(request: _LedgerRequest): (_LedgerError | None) =>
    // Begin validated the connection's binding. Comparing it to the saved
    // binding can read up to 2 MiB of names per record after a restart.
    let k = _file.request
    if (request.binding isnt k.binding) or (request.session != k.session) or
      (request.cp_id != k.cp_id)
    then
      request.check(_state, k.cp_id)
    end

  fun ref dispose() =>
    _file.close()
    _file.dir.dispose()

  fun ref add(
    request: _LedgerRequest,
    sequence: U64,
    frame: U64,
    ordinal: U64,
    chunks: Array[ByteSeq] val)
    : (_LiveFailure | None)
  =>
    match _check(request)
    | let err: _LedgerError => return err
    end
    let io = _file.dir.io
    let result =
      if io.fail("attempt-record") then _SegmentIOError
      else _stream.add(sequence, frame, ordinal, chunks)
      end
    match \exhaustive\ result
    | let err: _SegmentError => _file.failure("record", err)
    | None => io.after("attempt-record")
    end

  fun ref prepare(request: _LedgerRequest, worker: _LedgerReceipt)
    : (_PreparedLedger | _LiveFailure)
  =>
    match _check(request)
    | let err: _LedgerError => return err
    end
    let d = _file.dir
    let result =
      if d.io.fail("attempt-trailer") then _SegmentIOError
      else _stream.finish(worker)
      end
    let r =
      match \exhaustive\ result
      | let err: _SegmentError => return _file.failure("trailer", err)
      | let local: _LedgerReceipt => local
      end
    d.io.after("attempt-trailer")
    let next =
      match \exhaustive\ _state.prepare(request.session, r)
      | let err: _LedgerError => return err
      | let prepared: _LedgerState => prepared
      end
    match _file.seal()
    | let err: String => return err
    end
    match _LedgerManifestIO.install(d, next, "prepare-")
    | let err: String => err + " (prepare checkpoint " + r.cp_id.string() + ")"
    else _PreparedLedger._create(d, next, r)
    end

class _WritingLedger
  var _active: (_ActiveAttempt | None)

  new _create(active: _ActiveAttempt) => _active = active

  fun ref dispose() =>
    match _active = None
    | let a: _ActiveAttempt => a.dispose()
    end

  fun ref add(
    request: _LedgerRequest,
    sequence: U64,
    frame: U64,
    ordinal: U64,
    chunks: Array[ByteSeq] val)
    : (_LiveFailure | None)
  =>
    match \exhaustive\ _active
    | None => _LedgerClosed
    | let a: _ActiveAttempt =>
      match \exhaustive\ a.add(request, sequence, frame, ordinal, chunks)
      | None => None
      | let err: _LiveFailure =>
        dispose()
        err
      end
    end

  fun ref prepare(request: _LedgerRequest, worker: _LedgerReceipt)
    : (_PreparedLedger | _LiveFailure)
  =>
    match \exhaustive\ _active = None
    | None => _LedgerClosed
    | let a: _ActiveAttempt =>
      match \exhaustive\ a.prepare(request, worker)
      | let p: _PreparedLedger => p
      | let err: _LiveFailure =>
        a.dispose()
        err
      end
    end
