// The owner forwards only its own client's events. On failure or cancellation
// it calls stop and waits for client settlement before dispose.
class _ReconcilingListener
  embed _handoff: _PairHandoff
  let _dir: _PairDirectory
  let _restored: _RestoredListener
  let _frame: U64
  var _waiting: Bool = true
  let decision: _WorkerDecision

  new _create(
    d: _PairDirectory,
    driver: _Driver iso,
    prior: _RestoredListener,
    start: _WorkerDecision)
  =>
    _frame = driver.original_frame()
    _handoff = _PairHandoff._create(d, consume driver)
    _dir = d
    _restored = prior
    decision = start

  fun ref stop() => _waiting = false

  fun ref dispose() =>
    stop()
    _handoff.dispose()

  fun ref output(turn: _OutputTurn): (_ReconciledListener | String) =>
    if not (_waiting = false) then return _PairEpochWrite.closed() end
    match turn.event
    | let ready: _OutputReady if _matches(ready) =>
      // STATE omits the segment location. Wait for READY before removing
      // the preparation.
      if decision.discard isnt None then
        match _PairResolution.discard(_dir)
        | let err: String => return err
        end
      end
      try
        (let d, let driver) = _handoff.take()?
        _ReconciledListener._create(d, consume driver, _restored, turn, ready)
      else _PairEpochWrite.closed()
      end
    else "checkpoint / unexpected receiver reply"
    end

  fun _matches(ready: _OutputReady): Bool =>
    let s = ready.state
    (ready.startup is decision) and (s.fence == decision.session) and
      s.binding.matches(decision.binding) and (s.next is None) and
      _SameHead(s.head, decision.receipt) and (ready.position() == _frame)

class _ReconciledListener
  embed _handoff: _PairHandoff
  let restored: _RestoredListener
  let turn: _OutputTurn
  let ready: _OutputReady
  let reply: _PairReconciled

  new _create(
    d: _PairDirectory,
    driver: _Driver iso,
    prior: _RestoredListener,
    turn': _OutputTurn,
    ready': _OutputReady)
  =>
    _handoff = _PairHandoff._create(d, consume driver)
    restored = prior
    turn = turn'
    ready = ready'
    reply = _PairReconciled(prior.proposal)

  fun ref dispose() => _handoff.dispose()

  fun ref take(): (_PairDirectory, _Driver iso^) ? => _handoff.take()?
