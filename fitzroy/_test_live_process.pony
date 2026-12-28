use files = "files"

primitive \nodoc\ _TestLiveProcess
  fun apply(env: Env, root: files.FilePath, c: files.FilePath, mode: String) ?
  =>
    let l = _TestWorkerFixture.file(root, "listener")?
    let s = _PairFixture.counters()?
    if mode.at("check-") then
      env.out.print(_resume(c, l, s, mode.substring(6))?)
      return
    end
    if mode.at("recover-") then
      _resume(c, l, s, mode, _KillLedger(root, mode))?
      error
    end
    if not l.mkdir() then error end
    _seed(c, s.left, 7)?
    _seed(l, s.right, 0)?
    let ops = _KillLedger(root, mode)
    let f = _TestLivePair
    let left = f.open(c, s.left.role, ops)?
    let right = f.open(l, s.right.role, ops)?
    let job = f.prepare(right, s) as _PreparingPair
    let p = f.finish(job)? as _PreparedPair
    let commit = f.decide(left, s, p.message) as _DecidingPair
    let decision = f.finish(commit)? as _DecidedPair
    p.promote(decision.message) as _OutputPrepared
    error

  fun _seed(path: files.FilePath, spec: _CommittedCoordSpec, floor: U64) ? =>
    let f = _TestPairFiles(spec.role)?
    let bytes = f.bytes(_TestWorkerFixture.id(), 7, floor where job = spec)?
    f.seed(path, bytes, 10)?

  fun _resume(
    c: files.FilePath,
    l: files.FilePath,
    s: _PairSample,
    point: String,
    crash: (_LedgerOps | None) = None)
    : String ?
  =>
    let source = _open(c, s.left)?
    let listener = _open(l, s.right, crash)?
    let verify = point.at("recover-") and (crash is None)
    if verify then
      _restarted(source, 8)?
      _restarted(listener, 0)?
    end
    let r = source.reserve(listener.summary() as _PairSummary) as _ReservedPair
    if verify and (r.installed.epoch != 9) then error end
    let action = r.message.recover_msg.action
    match point
    | "prepare-step" | "prepare-close" =>
      if not listener.pending then error end
      action as _ActionFresh
    | "prepare-rename" | "prepare-confirm" | "decide-step" | "decide-close" =>
      if source.pending != point.at("decide-") then error end
      action as _ActionDiscardPreparedAndFresh
    | "decide-rename" | "decide-confirm" =>
      action as _ActionRollForwardPrepared
    | "promote-rename" | "promote-confirm" => action as _ActionRestoreCurrent
    | "recover-promote" | "recover-promoted" =>
      if verify then action as _ActionRestoreCurrent
      else action as _ActionRollForwardPrepared
      end
    | "recover-discard" | "recover-discarded" =>
      if verify then
        if (source.current isnt None) or (listener.current isnt None) then
          error
        end
        action as _ActionFresh
      else action as _ActionDiscardPreparedAndFresh
      end
    else error
    end
    let adopted = listener.adopt(r.message) as _AdoptedPair
    let confirmed = r.confirm(adopted.ready) as _ConfirmedPair
    let a = _TestActivate(confirmed.activate())? as _RestoredConnector
    let b = _TestActivate(adopted.activate())? as _RestoredListener
    if crash isnt None then
      let w = a.authorize() as _WaitingConnector
      let peer = b.reconcile(w.message) as _ReconcilingListener
      if point.at("recover-discard") then _aborted(peer, s)? end
      error
    end
    (let left, let src) = a.take()?
    (let right, let dest) = b.take()?
    let run = _CutRun.bound(consume src, consume dest)
    run.run("a")? as None
    left.dispose()
    right.dispose()
    if run.records.size() != 1 then error end
    (let frame, let value) = run.records(0)?
    frame.string() + " " + value

  // Model the receiver's READY after it aborts the undecided preparation.
  fun _aborted(peer: _ReconcilingListener, s: _PairSample) ? =>
    let d = peer.decision
    if (d.session != 8) or (d.receipt isnt None) or
      (not d.binding.matches(s.confirmed.binding)) or
      (not s.receipt.matches(d.discard as _LedgerReceipt))
    then
      error
    end
    let state = _LedgerState._create(s.confirmed.binding, 8, None, None)
    peer.output(_OutputTurn(_OutputReady(state, 88, d))) as _ReconciledListener

  fun _restarted(store: _VerifiedPairStore, floor: U64) ? =>
    if store.pending or (store.prepared isnt None) or
      ((store.epoch as _EpochRecord).epoch != 8) or (store.floor() != floor)
    then
      error
    end

  fun _open(
    path: files.FilePath,
    spec: _CommittedCoordSpec,
    ops: (_LedgerOps | None) = None)
    : _VerifiedPairStore ?
  =>
    let job =
      _PairStorage.open(path, spec, _TestWorkerFixture.id(), ops)
        as _OpeningPair
    var turns: USize = 0
    while turns < 32 do
      match job.step()
      | _StepProgress => turns = turns + 1
      | let store: _VerifiedPairStore => return store
      else error
      end
    end
    error
