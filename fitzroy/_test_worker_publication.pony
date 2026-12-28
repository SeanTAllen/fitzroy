use files = "files"
use pt = "pony_test"

class \nodoc\ iso _TestWorkerPublication is pt.UnitTest
  fun name(): String => "ledger/worker/publication"

  fun apply(h: pt.TestHelper) ? =>
    let root = _ReceiverFixture.root(h)?
    let combined =
      "sync pending failed / checkpoint / storage / close pending failed"
    let faults =
      [ ("create", "create pending failed")
        ("write", "write pending failed")
        ("flush", "flush pending failed")
        ("sync", "sync pending failed")
        ("close", "close pending failed")
        ("rename", "rename pending failed")
        ("confirm", "directory sync failed")
        ("invalid", combined) ]
    for genesis in [false; true].values() do
      let x = _TestPublication(genesis)?
      for (point, reason) in faults.values() do
        let dir = _SubDir(h, root, genesis.string() + point)?
        let io = _TestPublishProbe(h, dir, point)
        let run = x.start(dir, io)?
        let w = run.worker
        let prior = w.decision()
        let result = _TestSaveWorker(run, x.vote) as String
        h.assert_eq[String]("checkpoint / storage / " + reason, result, point)
        h.assert_true(io.hit, point)
        h.assert_true(w.stopped(), point)
        h.assert_true(w.decision() is prior)
        w.step() as String
        _WorkerLocks(h, dir, false, true)?
        h.assert_true(w.dispose() is None)
        _WorkerLocks(h, dir, false, false)?
        let closed: USize =
          if (point == "create") or (point == "invalid") then 0 else 1 end
        h.assert_eq[USize](closed, io.closes, point)
        _trace(h, io, point)?
        let pending: (_Bytes | None) =
          match point
          | "create" | "confirm" => None
          | "write" | "flush" => []
          else x.next
          end
        x.check(dir, point == "confirm", pending)?
        x.reopen(dir, point == "confirm")?
      end
    end
    _collision(h, _SubDir(h, root, "collision")?)?
    for point in ["ok"; "close"].values() do
      _cancel(h, _SubDir(h, root, point)?, point)?
    end

  fun _trace(h: pt.TestHelper, io: _TestPublishProbe, point: String) ? =>
    let want = Array[String]
    let stop = if point == "invalid" then "sync" else point end
    let steps =
      [ "create"; "write"; "flush"; "sync"; "close"; "rename"; "confirm" ]
    for step in steps.values() do
      if step == stop then break end
      want.push(step)
    end
    match point
    | "write" | "flush" | "sync" => want.push("close")
    end
    h.assert_array_eq[String](want, io.done, point)
    if not io.hit then error end

  fun _collision(h: pt.TestHelper, dir: files.FilePath) ? =>
    let x = _TestPublication()?
    let run = x.start(dir)?
    let bytes = "collision".array()
    _CoordApp.write_raw(_TestWorkerFixture.file(dir, "output.pending")?, bytes)?
    let failure = _TestSaveWorker(run, x.vote) as String
    h.assert_eq[String]("checkpoint / storage / create pending failed", failure)
    x.check(dir, false, bytes)?
    run.worker.dispose()
    x.reopen(dir, false)?

  fun _cancel(h: pt.TestHelper, dir: files.FilePath, point: String) ? =>
    let x = _TestPublication()?
    let io = _TestPublishProbe(h, dir, point)
    let run = x.start(dir, io)?
    let w = run.worker
    run.begin(x.vote where bytes = 1)?
    w.step() as _StepProgress
    h.assert_true(w.paused())
    let result = w.dispose()
    if point == "close" then
      h.assert_true(io.hit)
      h.assert_eq[String](
        "checkpoint / storage / close pending failed", result as String)
    else h.assert_true(result is None)
    end
    h.assert_true(w.stopped())
    x.check(dir, false, [])?
    _WorkerLocks(h, dir, false, false)?
    let next = x.open(dir)?
    w.step() as String
    h.assert_true(w.dispose() is None)
    h.assert_eq[USize](1, io.closes)
    _WorkerLocks(h, dir, false, true)?
    next.dispose()
    x.check(dir, false where session = 9)?

primitive \nodoc\ _TestSaveWorker
  fun apply(run: _TestWorkerDrive, vote: _LedgerReceipt)
    : (_WorkerCommit | String)
  =>
    let w = run.worker
    match w.prepare()
    | let err: String => return err
    end
    let turn = _OutputTurn(_OutputPrepared(run.ready, vote))
    match w.output(turn)
    | let err: String => return err
    end
    var steps: USize = 0
    while steps < 16 do
      steps = steps + 1
      match \exhaustive\ w.step()
      | _StepProgress => None
      | let result: (_WorkerCommit | String) => return result
      end
    end
    "publication timeout"
