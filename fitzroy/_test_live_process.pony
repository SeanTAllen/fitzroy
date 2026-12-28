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
    point: String)
    : String ?
  =>
    let source = _open(c, s.left)?
    let listener = _open(l, s.right)?
    let r = source.reserve(listener.summary() as _PairSummary) as _ReservedPair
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
    | "promote-rename" | "promote-confirm" =>
      action as _ActionRestoreCurrent
    else error
    end
    let adopted = listener.adopt(r.message) as _AdoptedPair
    let confirmed = r.confirm(adopted.ready) as _ConfirmedPair
    let a = _TestActivate(confirmed.activate())? as _RestoredConnector
    let b = _TestActivate(adopted.activate())? as _RestoredListener
    (let left, let src) = a.take()?
    (let right, let dest) = b.take()?
    let run = _CutRun.bound(consume src, consume dest)
    run.run("a")? as None
    left.dispose()
    right.dispose()
    if run.records.size() != 1 then error end
    (let frame, let value) = run.records(0)?
    frame.string() + " " + value

  fun _open(path: files.FilePath, spec: _CommittedCoordSpec)
    : _VerifiedPairStore ?
  =>
    let job =
      _PairStorage.open(path, spec, _TestWorkerFixture.id()) as _OpeningPair
    var turns: USize = 0
    while turns < 32 do
      match job.step()
      | _StepProgress => turns = turns + 1
      | let store: _VerifiedPairStore => return store
      else error
      end
    end
    error
