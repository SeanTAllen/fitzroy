use files = "files"
use pt = "pony_test"

class \nodoc\ iso _TestWorkerIO is pt.UnitTest
  fun name(): String => "ledger/worker/publication-io"

  fun apply(h: pt.TestHelper) ? =>
    let root = _ReceiverFixture.root(h)?
    let x = _TestPublication()?
    for phase in ["step"; "flush"].values() do
      for fault in ["zero"; "error"; "close"].values() do
        let dir = _SubDir(h, root, phase + "-" + fault)?
        let io = _TestPublishProbe(h, dir, fault)
        io.limits = [2; if fault == "zero" then 0 else -1 end]
        let run =
          if phase == "step" then
            x.seed(dir)?
            let active = _TestWorkerDrive(x.open(dir, io)?)?
            // The key alone exceeds the file output buffer.
            let key = String.from_array(_LedgerFixture.bytes(65, 65_537))
            let result = active.frame(key)?
            h.assert_eq[String](key + "=10", result(0)?)
            active
          else x.start(dir, io)?
          end
        let reason = _TestSaveWorker(run, x.vote) as String
        let primary =
          if phase == "step" then "checkpoint / write / IO failed"
          else "checkpoint / storage / flush pending failed"
          end
        let expected: String =
          if fault == "close" then
            primary + " / checkpoint / storage / close pending failed"
          else primary
          end
        h.assert_eq[String](expected, reason)
        h.assert_eq[Bool](fault == "close", io.hit)
        h.assert_eq[USize](2, (io.writer as _ScriptedRawWriter).calls)
        h.assert_eq[USize](1, io.closes)
        h.assert_false(io.done.contains("flush"))
        h.assert_true(run.worker.stopped())
        run.worker.dispose()
        x.check(dir, false, "FZ".array())?
        x.reopen(dir, false)?
      end
    end
    _header(h, _SubDir(h, root, "header")?)?
    _success(h, _SubDir(h, root, "short")?, x)?
    _entries(h, _SubDir(h, root, "entries")?, x)?

  fun _success(h: pt.TestHelper, dir: files.FilePath, x: _TestPublication) ? =>
    let io = _TestPublishProbe(h, dir)
    io.limits = [1; 3; 2]
    let run = x.start(dir, io)?
    let w = run.worker
    let prior = w.decision()
    run.begin(x.vote where bytes = 1)?
    w.step() as _StepProgress
    x.check(dir, false, [])?
    let commit = w.step() as _WorkerCommit
    h.assert_true(commit.turn is run.turn)
    h.assert_true(commit.decision.check(run.ready.state, x.vote) is None)
    h.assert_true(w.decision() is prior)
    h.assert_true(w.paused())
    h.assert_eq[USize](4, (io.writer as _ScriptedRawWriter).calls)
    h.assert_array_eq[String](
      [ "create"; "write"; "step"; "flush"; "sync"; "close"; "rename"
        "confirm" ],
      io.done)
    h.assert_eq[USize](1, io.closes)
    x.check(dir, true)?
    run.confirm(x.vote)?
    h.assert_true(w.idle())
    h.assert_true(w.decision() isnt prior)
    h.assert_array_eq[String](["a=30"], run.frame("a")?)
    w.dispose()
    x.reopen(dir, true)?

  fun _entries(h: pt.TestHelper, dir: files.FilePath, x: _TestPublication) ? =>
    x.seed(dir)?
    let run = _TestWorkerDrive(x.open(dir)?)?
    h.assert_array_eq[String](["b=10"], run.frame("b")?)
    run.begin(x.vote where entries = 1)?
    run.worker.step() as _StepProgress
    run.worker.step() as _WorkerCommit
    run.worker.dispose()
    let again = _TestWorkerDrive(x.open(dir)?)?
    h.assert_array_eq[String](["a=20"], again.frame("a")?)
    h.assert_array_eq[String](["b=20"], again.frame("b")?)
    again.worker.dispose()

  fun _header(h: pt.TestHelper, dir: files.FilePath) ? =>
    let revision = String.from_array(_LedgerFixture.bytes(65, 65_537))
    let job = _TestCommittedFixture.job(_CoordApp.filtered_keyed(), revision)?
    let f = _TestWorkerFixture
    f.seed(dir, f.bytes(job, f.id(), 7)?)?
    let io = _TestPublishProbe(h, dir)
    io.limits = [2; -1]
    let w = _TestReserve(dir, job, f.id(), io)? as _ReservedWorker
    let prior = w.decision()
    let run = _TestWorkerDrive(w)?
    h.assert_array_eq[String](["a=10"], run.frame("a")?)
    run.prepare()?
    let g = _LedgerFixture
    let r = _LedgerReceipt(prior.binding, 8, 1, 0, g.bytes(0), 1, 1, g.bytes(3))
    let turn = _OutputTurn(_OutputPrepared(run.ready, r))
    h.assert_eq[String](
      "checkpoint / write / IO failed", w.output(turn) as String)
    h.assert_true(w.decision() is prior)
    h.assert_true(w.stopped())
    h.assert_array_eq[String](["create"; "close"], io.done)
    h.assert_eq[USize](2, (io.writer as _ScriptedRawWriter).calls)
    h.assert_eq[USize](1, io.closes)
    f.verify(dir, f.bytes(job, f.id(), 8)?, 42 where pending = "FZ".array())?
    _WorkerLocks(h, dir, false, true)?
    w.dispose()
    let next = _WorkerFrames.open(dir, job)?
    h.assert_true(next.decision().receipt is None)
    f.verify(dir, f.bytes(job, f.id(), 9)?)?
    next.dispose()
