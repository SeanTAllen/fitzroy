// The owner delivers peer replies after the corresponding write completes.
// It holds the directory lock through link shutdown.
class _PairConnector
  let _dir: _PairDirectory
  let _driver: _Driver
  let _spec: _CommittedCoordSpec
  let _installed: _EpochRecord
  var _confirmed: (_ImageMeta | None)
  var _phase: _ConnectorPhase = _ConnectorAvailable
  var _sequence: U64 = 0

  new create(peer: _ReconciledConnector) ? =>
    _spec = peer.restored.saved.spec
    _installed = peer.restored.installed
    _confirmed =
      match peer.restored.decision
      | let prior: _PairDecision => prior.meta
      end
    (let d, let driver) = peer.take()?
    _dir = d
    _driver = consume driver

  fun status(ready: Bool): _StatusPhase =>
    match _phase
    | let _: String | _LedgerClosed => _Finished
    | let _: _CoordEnd | _StepDone => _Draining
    else if ready then _Running else _Uninitialized end
    end

  fun key_counts(): Array[USize] val => _driver.key_counts()

  fun saved(): U64 =>
    match _confirmed
    | let meta: _ImageMeta => meta.position
    else 0
    end

  fun _checkpoint(): U64 =>
    match _confirmed
    | let meta: _ImageMeta => meta.cp_id
    else 0
    end

  fun ref start(payload: _Bytes): _ConnectorAdvance =>
    if (_phase isnt _ConnectorAvailable) or (not _driver.idle()) then
      return _unexpected("start")
    end
    let last = U64.max_value()
    if (_installed.epoch == last) or (_checkpoint() == last) or
      (_driver.records() == last)
    then
      return _fail("peer / worker exhausted")
    end
    _advance(_driver.start(payload))

  fun ref resume(): _ConnectorAdvance =>
    if (_phase is _ConnectorAvailable) and _driver.pending() then
      _advance(_driver.resume())
    else _unexpected("resume")
    end

  fun ref _advance(action: _Action): _ConnectorAdvance =>
    match \exhaustive\ action
    | let _: _Batch => _fail("output / unexpected sink group")
    | let chunks: Array[ByteSeq] val =>
      try _sequence = _sequence +? 1
      else return _fail("peer / transfer count overflow")
      end
      _phase = _ConnectorAwaitCredit
      chunks
    | let err: String => _fail(err)
    | None => _progress()
    end

  fun ref credit(msg: _CoordCredit): _ConnectorProgress =>
    if (_phase is _ConnectorAwaitCredit) and
      (msg.epoch == _installed.epoch) and (msg.sequence == _sequence) and
      _driver.written()
    then
      _phase = _ConnectorAvailable
      _progress()
    else _unexpected("credit")
    end

  fun _progress(): (_WorkerIdle | _WorkerPending) =>
    if _driver.pending() then _WorkerPending
    else _WorkerIdle(_driver.completed())
    end

  fun ref prepare(): (_CoordPrepare | String) =>
    if (_phase is _ConnectorAvailable) and _driver.idle() and
      (_driver.completed() > saved())
    then
      let cp =
        try _checkpoint() +? 1
        else return _fail("peer / checkpoint overflow")
        end
      match _driver.pause()
      | let pause: _DriverPause =>
        let req = _CoordPrepare(_installed.epoch, cp, pause.position)
        _phase = _ConnectorAwaitPrepared(req, pause)
        return req
      end
    end
    _unexpected("prepare")

  fun ref prepared(
    msg: _CoordPrepared,
    max_entries: USize = 64,
    max_bytes: USize = 262_144)
    : (_StepProgress | String)
  =>
    match _phase
    | let p: _ConnectorAwaitPrepared =>
      match \exhaustive\ _PairPublication.decide(
        _dir,
        _spec,
        _installed,
        _confirmed,
        p.request,
        msg,
        _driver,
        p.pause,
        max_entries,
        max_bytes)
      | let err: String => _fail(err)
      | let job: _DecidingPair =>
        _phase = _ConnectorDeciding(job, p.pause)
        _StepProgress
      end
    else _unexpected("prepared")
    end

  fun ref step(): (_StepProgress | _CoordCommit | String) =>
    match _phase
    | let d: _ConnectorDeciding =>
      match \exhaustive\ d.job.step()
      | _StepProgress => _StepProgress
      | let err: String => _fail(err)
      | let saved_decision: _DecidedPair =>
        // Recovery uses this decision now. The sender still has to wait
        // for the listener to confirm the receiver's commit.
        _phase = _ConnectorAwaitCommitted(saved_decision, d.pause)
        saved_decision.message
      end
    else _unexpected("step")
    end

  fun ref committed(msg: _CoordCommitted): (U64 | String) =>
    match _phase
    | let c: _ConnectorAwaitCommitted =>
      let meta = c.decision.meta
      if (msg.epoch == meta.commit_epoch) and (msg.cp_id == meta.cp_id) and
        _driver.unpause(c.pause)
      then
        _confirmed = meta
        _phase = _ConnectorAvailable
        return meta.position
      end
    end
    _unexpected("committed")

  fun ref finish(): (_CoordEnd | String) =>
    if (_phase is _ConnectorAvailable) and _driver.idle() and
      (_driver.completed() == saved())
    then
      let msg = _CoordEnd(_installed.epoch, _sequence, saved())
      _phase = msg
      msg
    else _unexpected("end")
    end

  fun ref drained(msg: _CoordDrained): (_CoordConfirm | String) =>
    match _phase
    | let sent: _CoordEnd =>
      if (msg.epoch == sent.epoch) and (msg.sequence == sent.sequence) and
        (msg.count == sent.count)
      then
        _phase = _StepDone
        return _CoordConfirm(msg.epoch, msg.sequence, msg.count)
      end
    end
    _unexpected("drained")

  fun ref stop(reason: String): String => _fail(reason)

  fun ref _unexpected(op: String): String =>
    _fail("peer / unexpected connector " + op)

  fun ref _fail(reason: String): String =>
    match _phase
    | let first: String => return first
    | _LedgerClosed => return _PairEpochWrite.closed()
    end
    let first =
      match _ReplayResult(reason, _stop()).failure
      | let err: String => err
      else reason
      end
    _phase = first
    first

  fun ref _stop(): (String | None) =>
    let failure =
      match _phase
      | let d: _ConnectorDeciding => d.job.abort()
      | let _: String => return None
      end
    _driver.close()
    failure

  fun ref dispose(): (String | None) =>
    if _phase is _LedgerClosed then return None end
    let failure = _stop()
    _phase = _LedgerClosed
    _dir.dispose()
    failure
