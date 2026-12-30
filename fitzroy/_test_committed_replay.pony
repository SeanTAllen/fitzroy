use net = "net"
use files = "files"
use pt = "pony_test"

class \nodoc\ iso _TestCommittedReplay is pt.UnitTest
  fun name(): String => "replay/committed/barriers"

  fun apply(h: pt.TestHelper) ? =>
    let root = _ReceiverFixture.root(h)?
    for ending in [true; false].values() do
      for split in [true; false].values() do
        let dir = _SubDir(h, root, ending.string() + split.string())?
        let x = _TestReplayRun(h, dir, ending, split)?
        x.until_stage("drain")?
        _WorkerLocks(h, dir, false, true)?
        let result = x.owner.settled(x.target, _OutputFinished) as _ReplayResult
        h.assert_true(result.failure is None)
        h.assert_true(x.owner.settled(x.target, _OutputFinished) is None)
        h.assert_eq[USize](0, x.target.cancelled)
        _WorkerLocks(h, dir, false, false)?
      end
    end
    let bad = _TestReplayRun(h, _SubDir(h, root, "mismatch")?)?
    bad.until_stage("confirmation")?
    bad.reply(_OutputCommitted(bad.ready, bad.vote))?
    h.assert_true(bad.ctx.phase is _ReplayClosed)
    h.assert_eq[USize](1, bad.ctx.sent_frames.size())
    h.assert_eq[USize](1, bad.target.cancelled)
    let r = bad.owner.settled(bad.target, _OutputCancelled) as _ReplayResult
    h.assert_eq[String]("output / unexpected worker reply", r.failure as String)

class \nodoc\ iso _TestCommittedSettlement is pt.UnitTest
  fun name(): String => "replay/committed/settlement"

  fun apply(h: pt.TestHelper) ? =>
    let root = _ReceiverFixture.root(h)?
    let stages =
      [ "connecting"; "started"; "credit"; "vote"; "publication"
        "confirmation"; "ack"; "drain" ]
    for stage in stages.values() do
      for exit in ["stop"; "cancel"; "failure"; "finished"].values() do
        let path = _SubDir(h, root, stage + exit)?
        _case(h, _TestReplayRun(h, path)?, stage, exit)?
      end
    end
    _interrupt(h, root)?
    _faults(h, root)?
    _publication(h, _SubDir(h, root, "sync")?)?
    _rejections(h, root)?
    _ordering(h)?

  fun _case(
    h: pt.TestHelper,
    x: _TestReplayRun,
    stage: String,
    exit: String)
    ?
  =>
    x.until_stage(stage)?
    let s = x.owner
    let t = x.target
    if stage == "connecting" then
      h.assert_true(s.key_counts() is _CountsUnavailable)
    else
      h.assert_array_eq[USize]([], s.key_counts() as Array[USize] val)
    end
    let count = t.commands.size()
    let stale = _TestReplayTarget
    h.assert_true(s.output(stale, x.turn) is None)
    h.assert_true(s.settled(stale, _OutputFinished) is None)
    let stop = (exit == "stop") or (exit == "cancel")
    if stop then
      if exit == "stop" then _ReplayOps.fail(x.ctx, "first")
      else _ReplayOps.dispose(x.ctx)
      end
      h.assert_true(s.key_counts() is _CountsUnavailable)
      h.assert_true(s.stop("again") is None)
      h.assert_true(s.output(t, x.turn) is None)
      h.assert_true(s.settled(stale, "stale") is None)
      x.ctx.phase.step_checkpoint(x.ctx)
      x.ctx.phase.resume(x.ctx)
      h.assert_eq[USize](1, x.ctx.hard_close_calls)
    end
    _WorkerLocks(h, x.dir, false, true)?
    let outcome =
      if exit == "failure" then "lost"
      elseif exit == "stop" then _OutputCancelled
      else _OutputFinished
      end
    let report = s.settled(t, outcome) as _ReplayResult
    h.assert_true(s.key_counts() is _CountsUnavailable)
    if (stage == "drain") and (exit == "finished") then
      h.assert_true(report.failure is None)
    else
      let expected =
        match exit
        | "stop" => "first"
        | "cancel" => "input / cancelled"
        | "failure" => "lost"
        else "output / unexpected finish"
        end
      h.assert_eq[String](expected, report.failure as String, stage + exit)
    end
    _WorkerLocks(h, x.dir, false, false)?
    h.assert_true(s.settled(t, "twice") is None)
    h.assert_true(s.stop("late") is None)
    h.assert_true(s.output(t, x.turn) is None)
    h.assert_eq[USize](if stop then 1 else 0 end, t.cancelled)
    h.assert_eq[USize](count, t.commands.size())
    if (stage == "confirmation") and (exit == "failure") then
      _restart(h, x)?
    end

  fun _restart(h: pt.TestHelper, x: _TestReplayRun) ? =>
    let f = _TestWorkerFixture
    let s =
      _CommittedReplay(1, _CommittedStorage.open(x.dir, x.job, f.id()))
    var d = s.step_open()
    var n: USize = 0
    while (d is _StepProgress) and (n < 16) do
      d = s.step_open()
      n = n + 1
    end
    let decision = d as _WorkerDecision
    h.assert_eq[U64](2, decision.session)
    h.assert_true((decision.receipt as _LedgerReceipt).matches(x.vote))
    let target: _TestReplayTarget = _TestReplayTarget
    s.connected(target)
    let st = _RestoreLedger(decision.binding, 2, x.vote, None) as _LedgerState
    let turn = _OutputTurn(_OutputReady(st, 4096))
    h.assert_true(s.output(target, turn) is _ReplayListen)
    let ctx = _FakeReplayContext.committed(s)
    ctx.phase.on_started(ctx)
    let msg = _ReplayTestMsg.check_len(h, ctx.sent_frames(0)?)?
    (let pos, _) = _ReplayTestMsg.decode_resume(msg)?
    h.assert_eq[U64](1, pos)
    s.stop("cancel")
    s.settled(target, _OutputCancelled) as _ReplayResult

  fun _interrupt(h: pt.TestHelper, root: files.FilePath) ? =>
    let dir = _SubDir(h, root, "reserved")?
    let f = _TestWorkerFixture
    let job = _WorkerFrames.job()?
    _CommittedStorage.init(dir, job, f.gen()) as _Bytes
    let owner = _CommittedReplay(1, _CommittedStorage.open(dir, job, f.id()))
    h.assert_true(owner.key_counts() is _CountsUnavailable)
    owner.step_open() as _WorkerDecision
    h.assert_true(owner.key_counts() is _CountsUnavailable)
    _WorkerLocks(h, dir, false, true)?
    let report = owner.stop("setup failed") as _ReplayResult
    h.assert_eq[String]("setup failed", report.failure as String)
    _WorkerLocks(h, dir, false, false)?
    h.assert_true(owner.stop("late") is None)
    h.assert_true(owner.step_open() is None)
    let next = _WorkerFrames.open(dir, job)?
    h.assert_eq[U64](2, next.decision().session)
    next.dispose()

    let path = _SubDir(h, root, "extra")?
    let x = _TestReplayRun(h, path)?
    x.until_stage("drain")?
    x.reply(_OutputCredited)?
    h.assert_eq[USize](1, x.target.cancelled)
    _WorkerLocks(h, path, false, true)?
    let r = x.owner.settled(x.target, _OutputFinished) as _ReplayResult
    h.assert_eq[String]("output / reply during drain", r.failure as String)
    _WorkerLocks(h, path, false, false)?

  fun _faults(h: pt.TestHelper, root: files.FilePath) ? =>
    let dir = _SubDir(h, root, "recover")?
    let image = _TestWorkerImage()?
    image.seed(dir)?
    let probe = _TestRecoveryProbe(h, dir, "recover-close")
    let s = _CommittedReplay(1, image.open(dir, probe))
    h.assert_true(s.step_open() is _StepProgress)
    h.assert_true(s.key_counts() is _CountsUnavailable)
    _WorkerLocks(h, dir, false, true)?
    let start = s.stop("stop") as _ReplayResult
    h.assert_eq[String](
      "stop / checkpoint / storage / close current failed",
      start.failure as String)
    h.assert_true(s.step_open() is None)
    h.assert_true(s.stop("stop") is None)
    _CheckRecoveryClose(h, probe)?
    _WorkerLocks(h, dir, false, false)?
    let path = _SubDir(h, root, "publish")?
    let ops = _TestPublishProbe(h, path, "close")
    let x = _TestReplayRun(h, path where ops = ops)?
    x.until_stage("publication")?
    x.owner.stop("stop")
    _WorkerLocks(h, path, false, true)?
    let r = x.owner.settled(x.target, _OutputCancelled) as _ReplayResult
    h.assert_eq[String](
      "stop / checkpoint / storage / close pending failed", r.failure as String)
    h.assert_true(ops.hit)
    h.assert_eq[USize](1, ops.closes)
    _WorkerLocks(h, path, false, false)?

  fun _rejections(h: pt.TestHelper, root: files.FilePath) ? =>
    let cases: Array[(_OutputResult, String)] =
      [ (net.ConnectionFailedTCP, "connection failed")
        (net.ConnectionFailedDNS, "address lookup failed")
        (net.ConnectionFailedSSL, "TLS handshake failed")
        (net.ConnectionFailedTimeout, "connection timed out")
        (net.ConnectionFailedTimerError, "connect timer failed")
        (_OutputCancelled, "cancelled") ]
    for (i, pair) in cases.pairs() do
      let dir = _SubDir(h, root, "connect" + i.string())?
      let x = _TestReplayRun(h, dir)?
      (let result, let why) = pair
      let r = x.owner.settled(x.target, result) as _ReplayResult
      h.assert_eq[String]("output / " + why, r.failure as String)
      h.assert_eq[USize](0, x.target.cancelled)
      _WorkerLocks(h, dir, false, false)?
    end

  fun _publication(h: pt.TestHelper, path: files.FilePath) ? =>
    let ops = _TestPublishProbe(h, path, "confirm")
    let x = _TestReplayRun(h, path where ops = ops)?
    x.until_stage("publication")?
    let opening = _CommittedStorage.open(path, x.job, _TestWorkerFixture.id())
    let rival = _CommittedReplay(1, opening)
    let locked = rival.step_open() as String
    h.assert_eq[String]("checkpoint / storage / store locked", locked)
    h.assert_true(rival.key_counts() is _CountsUnavailable)
    let rejected = rival.stop(locked) as _ReplayResult
    h.assert_eq[String](locked, rejected.failure as String)
    h.assert_true(rival.stop(locked) is None)
    _WorkerLocks(h, path, false, true)?
    x.ctx.drain_checkpoint_steps()
    h.assert_true(ops.hit)
    h.assert_true(x.ctx.phase is _ReplayClosed)
    h.assert_eq[USize](2, x.target.commands.size())
    h.assert_eq[USize](1, x.ctx.sent_frames.size())
    h.assert_eq[USize](1, x.target.cancelled)
    _WorkerLocks(h, path, false, true)?
    let r = x.owner.settled(x.target, _OutputCancelled) as _ReplayResult
    h.assert_eq[String](
      "checkpoint / storage / directory sync failed", r.failure as String)
    _WorkerLocks(h, path, false, false)?
    _restart(h, x)?

  fun _ordering(h: pt.TestHelper) ? =>
    let shutdown = _CommittedLaunch
    let failed = _ReplayResult("close", None)
    h.assert_true(shutdown.stop("timeout"))
    h.assert_false(shutdown.stop("again"))
    let a = shutdown.settle(failed) as _ReplayResult
    h.assert_eq[String]("timeout / close", a.failure as String)
    h.assert_true(shutdown.settle(failed) is None)
    let early = _CommittedLaunch
    h.assert_true(early.settle(failed) is failed)
    h.assert_false(early.stop("late"))
    let ctx = _FakeReplayContext.synthetic("s1", 1, 0, 0)
    _ReplayOps.retire(ctx, ctx.phase, false)
    h.assert_eq[USize](0, ctx.hard_close_calls)
    _ReplayOps.attached(ctx, ctx.phase)
    h.assert_eq[USize](1, ctx.hard_close_calls)
    h.assert_true(ctx.phase is _ReplayClosed)
    h.assert_true(ctx.failed_reason is None)
    let active = _FakeReplayContext.synthetic("s1", 1, 0, 0)
    _ReplayOps.retire(active, active.phase, true)
    h.assert_true(active.failed_reason is None)
    h.assert_eq[USize](1, active.hard_close_calls)
    _ReplayOps.retire(active, active.phase, true)
    h.assert_eq[USize](1, active.hard_close_calls)
