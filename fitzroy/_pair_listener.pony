// The owner routes each turn from the current client once. It retains the
// lock until the client settles and the peer exchange ends.
class _PairListener
  let _dir: _PairDirectory
  let _driver: _Driver
  let _spec: _CommittedCoordSpec
  let _installed: _EpochRecord
  var _confirmed: _WorkerDecision
  var _phase: _ListenerPhase

  new create(start: _ReconciledListener) ? =>
    _confirmed = start.ready.startup as _WorkerDecision
    _installed = start.restored.installed
    _spec = start.restored.saved.spec
    _phase = _WorkerAvailable(start.ready, start.turn)
    (let d, let driver) = start.take()?
    _dir = d
    _driver = consume driver

  fun status(): _StatusPhase =>
    match _phase
    | let _: String | _LedgerClosed => _Finished
    | _WorkerFinishing | let _: _CoordDrained | _StepDone => _Draining
    else _Running
    end

  fun key_counts(): Array[USize] val => _driver.key_counts()

  fun ref transfer(body: _Bytes): _ListenerAdvance =>
    match _phase
    | let a: _WorkerAvailable if _driver.idle() =>
      if not a.ready.can_advance() then
        return _fail("output / worker exhausted")
      end
      _advance(a, _driver.start(body))
    else _unexpected("transfer")
    end

  fun ref resume(): _ListenerAdvance =>
    match _phase
    | let a: _WorkerAvailable if _driver.pending() =>
      _advance(a, _driver.resume())
    else _unexpected("resume")
    end

  fun ref _advance(a: _WorkerAvailable, action: _Action): _ListenerAdvance =>
    match \exhaustive\ action
    | let _: _Batch => _fail("output / unexpected sink group")
    | let chunks: Array[ByteSeq] val =>
      _phase = _WorkerAwaitCredit(a)
      _WorkerRecord(a.turn, _driver.output_frame(), chunks)
    | let err: String => _fail(err)
    | None => _progress()
    end

  fun _progress(): (_WorkerPending | _CoordCredit) =>
    if _driver.pending() then _WorkerPending
    else _CoordCredit(_installed.epoch, _driver.completed())
    end

  fun ref prepare(request: _CoordPrepare): (_WorkerPrepare | String) =>
    match _phase
    | let a: _WorkerAvailable if _driver.idle() and a.ready.can_advance() =>
      if (request.epoch == _installed.epoch) and
        (_LedgerSuccessor(_confirmed.receipt) is request.cp_id) and
        (request.position > a.ready.position()) and
        _PairImage.accepts(_spec, request.position, _driver.original_frame())
      then
        match _driver.pause()
        | let token: _DriverPause =>
          _phase = _ListenerVote(a, request, token)
          return _WorkerPrepare(a.turn, request.cp_id, request.position)
        end
      end
    end
    _unexpected("prepare")

  fun ref output(
    turn: _OutputTurn,
    max_entries: USize = 64,
    max_bytes: USize = 262_144)
    : _ListenerReply
  =>
    match (_phase, turn.event)
    | (let credit: _WorkerAwaitCredit, _OutputCredited) =>
      if (credit.spent.turn isnt turn) and _driver.written() then
        _phase = _WorkerAvailable(credit.spent.ready, turn)
        return _progress()
      end
    | (let w: _ListenerVote, let vote: _OutputPrepared) =>
      if w.ready is vote.prior then
        return
          match \exhaustive\ _PairPublication.prepare(
            _dir,
            _spec,
            _installed,
            _confirmed,
            w.request,
            vote,
            _driver,
            w.pause,
            max_entries,
            max_bytes)
          | let job: _PreparingPair =>
            _phase = _ListenerWriting(turn, w.pause, job)
            _StepProgress
          | let err: String => _fail(err)
          end
      end
    | (let c: _WorkerAwaitConfirmation, let ack: _OutputCommitted) =>
      let r = c.vote.receipt
      if c.matches(ack, _confirmed, r.position) and _driver.unpause(c.pause)
      then
        _driver.advance_floor(r.position)
        _confirmed =
          _WorkerDecision.checkpoint(_confirmed.binding, _installed.epoch, r)
        _phase = _WorkerAvailable(ack.ready, turn)
        return _CoordCommitted(_installed.epoch, r.cp_id)
      end
    end
    _unexpected("reply")

  fun ref step(): (_StepProgress | _CoordPrepared | String) =>
    match _phase
    | let w: _ListenerWriting =>
      match \exhaustive\ w.job.step()
      | _StepProgress => _StepProgress
      | let err: String => _fail(err)
      | let p: _PreparedPair =>
        _phase = _ListenerPrepared(w, p)
        p.message
      end
    else _unexpected("step")
    end

  fun ref commit(msg: _CoordCommit): (_WorkerCommit | String) =>
    match _phase
    | let p: _ListenerPrepared =>
      match \exhaustive\ p.prepared.promote(msg)
      | let err: String => _fail(err)
      | let vote: _OutputPrepared =>
        _phase = _WorkerAwaitConfirmation(p.pause, vote)
        let key = _LedgerRequest(_confirmed.binding, msg.epoch, msg.cp_id)
        _WorkerCommit(p.turn, _LiveCommit(key, vote.receipt))
      end
    else _unexpected("commit")
    end

  fun ref finish(msg: _CoordEnd): (_WorkerFinish | String) =>
    match _phase
    | let a: _WorkerAvailable if _driver.idle() =>
      // A filter can suppress the last input before it reaches this cut.
      if (msg.epoch == _installed.epoch) and
        (msg.sequence == _driver.completed()) and
        (msg.count == a.ready.position()) and
        (_driver.original_frame() <= msg.count)
      then
        _phase = _WorkerFinishing
        return _WorkerFinish(a.turn, msg.count)
      end
    end
    _unexpected("end")

  fun ref settled(result: _OutputResult): (_CoordDrained | String) =>
    if (_phase is _WorkerFinishing) and (result is _OutputFinished) then
      let count =
        match _confirmed.receipt
        | let r: _LedgerReceipt => r.position
        else U64(0)
        end
      let done = _CoordDrained(_installed.epoch, _driver.completed(), count)
      _phase = done
      done
    else _fail(_OutputError(result))
    end

  fun ref confirm(msg: _CoordConfirm): (_StepDone | String) =>
    match _phase
    | let done: _CoordDrained =>
      if (msg.epoch == done.epoch) and (msg.sequence == done.sequence) and
        (msg.count == done.count)
      then
        _phase = _StepDone
        return _StepDone
      end
    end
    _unexpected("confirm")

  fun ref stop(reason: String): String => _fail(reason)

  fun ref _unexpected(op: String): String =>
    _fail("peer / unexpected listener " + op)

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
      | let w: _ListenerWriting => w.job.abort()
      | let p: _ListenerPrepared => p.prepared.abort()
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
