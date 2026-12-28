use pt = "pony_test"

class \nodoc\ iso _TestWorkerOpening is pt.UnitTest
  fun name(): String => "ledger/worker/recovery-turns"

  fun apply(h: pt.TestHelper) ? =>
    let root = _ReceiverFixture.root(h)?
    let x = _TestWorkerImage()?
    let dir = _SubDir(h, root, "turns")?
    x.seed(dir)?
    for entries in [as USize: 0; 1].values() do
      for mask in [as USize: 10; 58].values() do
        let path = _SubDir(h, root, entries.string() + "-" + mask.string())?
        x.seed(path, 7, mask)?
        let result = x.open(path, None, entries, 1 - entries)
        h.assert_eq[String](
          "checkpoint / read / invalid budget", result as String)
        x.verify(path, 7, mask)?
        _WorkerLocks(h, path, false, false)?
      end
    end
    let fresh = _SubDir(h, root, "genesis")?
    x.seed(fresh, 7, 42)?
    let cancel = _TestRecoveryProbe(h, fresh)
    let initial = x.open(fresh, cancel) as _OpeningWorker
    h.assert_true(x.open(fresh) is _StoreLocked)
    _closed(h, initial)?
    h.assert_array_eq[String](["lock"; "unlock"], cancel.trace.calls)
    x.verify(fresh, 7, 42)?
    _WorkerLocks(h, fresh, false, false)?
    (let first, let count) = x.finish(x.open(fresh) as _OpeningWorker)?
    h.assert_eq[USize](1, count)
    h.assert_eq[U64](8, first.decision.session)
    h.assert_true(first.decision.receipt is None)
    first.dispose()
    x.verify(fresh, 8, 10)?

    for progress in [false; true].values() do
      let probe = _TestRecoveryProbe(h, dir)
      let work = x.open(dir, probe) as _OpeningWorker
      let input = probe.input as _TestRecoveryInput
      h.assert_eq[USize](9 + x.job.description.size() + 144, input.bytes)
      h.assert_ne[I32](-1, input.fd.fd())
      h.assert_true(x.open(dir) is _StoreLocked)
      if progress then
        h.assert_true(work.step() is _StepProgress)
        h.assert_true(x.open(dir) is _StoreLocked)
      end
      let calls = input.reads
      h.assert_true(work.dispose() is None)
      h.assert_true(work.dispose() is None)
      _closed(h, work)?
      h.assert_eq[USize](calls, input.reads)
      _CheckRecoveryClose(h, probe)?
      x.verify(dir, 7, 58)?
      _WorkerLocks(h, dir, false, false)?
    end

    let probe = _TestRecoveryProbe(h, dir)
    let opening = x.open(dir, probe) as _OpeningWorker
    (let worker, let steps) = x.finish(opening)?
    h.assert_eq[USize](4, steps)
    h.assert_eq[String]("a=30 b:3=10 8", x.resume(worker, 8)?)
    _CheckRecoveryClose(h, probe)?
    h.assert_array_eq[String](
      [ "lock"; "unlock"; "recover-open"; "recover-step"; "recover-step"
        "recover-step"; "recover-close"; "recover-clean"; "recover-sync"
        "reserve-create"; "reserve-write"; "reserve-sync"; "reserve-close"
        "reserve-rename"; "reserve-publish" ],
      probe.trace.calls)
    x.verify(dir, 8)?
    _closed(h, opening)?
    h.assert_true(x.open(dir) is _StoreLocked)
    worker.dispose()
    h.assert_true(worker.driver.pause() is _DriverStopped)
    let next = x.open(dir, None, 64, 1) as _OpeningWorker
    (let again, let calls) = x.finish(next)?
    h.assert_eq[USize](6, calls)
    h.assert_eq[String]("a=30 b:3=10 9", x.resume(again, 9)?)
    _closed(h, opening)?
    _closed(h, next)?
    worker.dispose()
    h.assert_true(again.driver.idle())
    h.assert_true(x.open(dir) is _StoreLocked)
    again.dispose()
    x.verify(dir, 9)?
    _WorkerLocks(h, dir, false, false)?

  fun _closed(h: pt.TestHelper, opening: _OpeningWorker) ? =>
    h.assert_true(opening.dispose() is None)
    h.assert_eq[String](
      "checkpoint / storage / opening closed", opening.step() as String)

primitive \nodoc\ _CheckRecoveryClose
  fun apply(h: pt.TestHelper, probe: _TestRecoveryProbe) ? =>
    h.assert_false(probe.early)
    h.assert_eq[USize](1, probe.closes)
    h.assert_eq[I32](-1, (probe.input as _TestRecoveryInput).fd.fd())
