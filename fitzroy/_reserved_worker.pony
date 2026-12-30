// One owner drives a reserved session. On cancellation it stops forwarding
// events and waits for the client to settle before disposing this worker.
class _ReservedWorker
  let _dir: _OutputDirectory
  let _spec: _CommittedSpec
  let _driver: _Driver
  var _flushing: Bool = false
  var _confirmed: _WorkerDecision
  var _phase: _WorkerPhase = _WorkerAwaitReady

  new _create(
    dir: _OutputDirectory,
    spec: _CommittedSpec,
    driver: _Driver iso,
    decision': _WorkerDecision)
  =>
    _dir = dir
    _spec = spec
    _driver = consume driver
    _confirmed = decision'

  // Only a fresh reservation may start a client. After COMMITTED this
  // view can include a receipt from the current session.
  fun decision(): _WorkerDecision => _confirmed
  fun completed(): U64 => _driver.completed()
  fun key_counts(): Array[USize] val => _driver.key_counts()
  fun pending(): Bool => _driver.pending()
  fun idle(): Bool => _driver.idle()
  fun paused(): Bool => _driver.paused()
  fun stopped(): Bool => _driver.stopped()

  fun ref start(payload: _Bytes): _WorkerAdvance =>
    match _phase
    | let a: _WorkerAvailable if idle() =>
      if _spec.replay.windowed then
        if _driver.finalized() then
          return _fail("input / stream already ended")
        end
        // Leave room for a separate END checkpoint even at interval one.
        if _driver.records() >= (U64.max_value() - 1) then
          return _fail("output / worker exhausted")
        end
      end
      if (not a.ready.can_advance()) or (_driver.records() == U64.max_value())
      then
        return _fail("output / worker exhausted")
      end
      _advance(a, _driver.start(payload))
    else _unexpected("start")
    end

  fun ref flush_windows(): (Bool | String) =>
    if (not _spec.replay.windowed) or (completed() == 0) or
      _driver.finalized()
    then
      return false
    end
    match _phase
    | let a: _WorkerAvailable if idle() =>
      // Commit and acknowledge all input before flushing the windows.
      if completed() > a.ready.position() then return false end
      if not a.ready.can_advance() then
        return _fail("output / worker exhausted")
      end
      _flushing = _driver.flush_windows()
      _flushing
    else _unexpected("flush")
    end

  fun ref resume(): _WorkerAdvance =>
    match _phase
    | let a: _WorkerAvailable if _driver.pending() =>
      _advance(a, _driver.resume())
    else _unexpected("resume")
    end

  fun ref _advance(a: _WorkerAvailable, action: _Action): _WorkerAdvance =>
    match \exhaustive\ action
    | let _: _Batch => _fail("output / unexpected sink group")
    | let chunks: Array[ByteSeq] val =>
      _phase = _WorkerAwaitCredit(a)
      let frame = if _flushing then U64(0) else _driver.output_frame() end
      _WorkerRecord(a.turn, frame, chunks)
    | let err: String => _fail(err)
    | None => _progress()
    end

  fun _progress(): (_WorkerIdle | _WorkerPending) =>
    if _driver.pending() then _WorkerPending else _WorkerIdle(completed()) end

  fun ref prepare(): (_WorkerPrepare | String) =>
    match _phase
    | let a: _WorkerAvailable if idle() and
      ((completed() > a.ready.position()) or
        (_flushing and _driver.finalized() and
          (completed() == a.ready.position()))) =>

      match (_LedgerSuccessor(_confirmed.receipt), _driver.pause())
      | (let cp: U64, let pause: _DriverPause) =>
        _phase = _WorkerAwaitVote(a.ready, pause)
        return _WorkerPrepare(a.turn, cp, pause.position)
      end
    end
    _unexpected("prepare")

  fun ref finish(): (_WorkerFinish | String) =>
    match _phase
    | let a: _WorkerAvailable if idle() and (completed() == a.ready.position())
    =>
      if _spec.replay.windowed and (completed() > 0) and
        (_flushing or not _driver.finalized())
      then
        return _unexpected("finish")
      end
      _phase = _WorkerFinishing
      _WorkerFinish(a.turn, completed())
    else _unexpected("finish")
    end

  fun ref output(
    turn: _OutputTurn,
    max_entries: USize = 64,
    max_bytes: USize = 262_144)
    : _WorkerReply
  =>
    match (_phase, turn.event)
    | (_WorkerAwaitReady, let ready: _OutputReady) =>
      if idle() and ready.matches(_confirmed, _confirmed.receipt, completed())
      then
        _phase = _WorkerAvailable(ready, turn)
        return _WorkerIdle(completed())
      end
    | (let credit: _WorkerAwaitCredit, _OutputCredited) =>
      if (credit.spent.turn isnt turn) and _driver.written() then
        _phase = _WorkerAvailable(credit.spent.ready, turn)
        return _progress()
      end
    | (let w: _WorkerAwaitVote, let vote: _OutputPrepared) =>
      return _publish(w, vote, turn, max_entries, max_bytes)
    | (let c: _WorkerAwaitConfirmation, let ack: _OutputCommitted) =>
      let r = c.vote.receipt
      if c.matches(ack, _confirmed, completed()) and _driver.unpause(c.pause)
      then
        _confirmed =
          _WorkerDecision.checkpoint(_confirmed.binding, _confirmed.session, r)
        _phase = _WorkerAvailable(ack.ready, turn)
        _flushing = false
        _dir.io.after("worker-confirmed")
        return _WorkerConfirmed(r)
      end
    end
    _unexpected("reply")

  fun ref _publish(
    w: _WorkerAwaitVote,
    vote: _OutputPrepared,
    turn: _OutputTurn,
    max_entries: USize,
    max_bytes: USize)
    : (_StepProgress | String)
  =>
    if (max_entries == 0) or (max_bytes == 0) then
      return _fail("checkpoint / write / invalid budget")
    end
    if (w.ready isnt vote.prior) or
      (not _CommittedImage._agrees(
        _spec, _confirmed, vote, _driver, w.pause.position))
    then
      return _fail("checkpoint / write / inconsistent output decision")
    end
    match \exhaustive\ _OpenPublication(_dir, turn, vote, w.pause)
    | let err: String => _fail(err)
    | let publication: _WorkerPublication =>
      _phase = publication
      match publication.start(
        _spec, _confirmed, _driver, max_entries, max_bytes)
      | let err: String => _fail(err)
      else _StepProgress
      end
    end

  fun ref step(): (_StepProgress | _WorkerCommit | String) =>
    match _phase
    | let p: _WorkerPublication =>
      match \exhaustive\ p.step()
      | _StepProgress => _StepProgress
      | let err: String => _fail(err)
      | _StepDone =>
        // Recovery now uses this receipt even if the client never sends
        // COMMIT. Input acknowledgment still requires COMMITTED.
        _phase = _WorkerAwaitConfirmation(p.pause, p.vote)
        let r = p.vote.receipt
        let key =
          _LedgerRequest(_confirmed.binding, _confirmed.session, r.cp_id)
        _WorkerCommit(p.turn, _LiveCommit(key, r))
      end
    else _unexpected("step")
    end

  fun ref _unexpected(op: String): String =>
    _fail("output / unexpected worker " + op)

  fun ref _fail(reason: String): String =>
    match _stop()
    | let err: String => reason + " / " + err
    else reason
    end

  fun ref _stop(): (String | None) =>
    if _phase is _LedgerClosed then return None end
    let err =
      match _phase = _WorkerFailed
      | let active: _WorkerPublication => active.abort()
      end
    _driver.close()
    err

  fun ref dispose(): (String | None) =>
    let err = _stop()
    _phase = _LedgerClosed
    _dir.dispose()
    err
