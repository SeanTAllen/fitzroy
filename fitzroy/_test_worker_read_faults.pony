use pt = "pony_test"

class \nodoc\ iso _TestWorkerReadFaults is pt.UnitTest
  fun name(): String => "ledger/worker/recovery-faults"

  fun apply(h: pt.TestHelper) ? =>
    let root = _ReceiverFixture.root(h)?
    let x = _TestWorkerImage()?
    let f = _TestWorkerFixture
    let cases =
      [ ("recover-open", "open current failed")
        ("recover-close", "close current failed")
        ("recover-clean", "remove pending failed")
        ("recover-sync", "directory sync failed")
        ("reserve-clean", "cleanup failed")
        ("reserve-create", "output epoch create failed")
        ("reserve-write", "output epoch write failed")
        ("reserve-flush", "output epoch flush failed")
        ("reserve-sync", "file sync failed")
        ("reserve-close", "output epoch close failed")
        ("reserve-rename", "rename failed")
        ("reserve-publish", "directory sync failed") ]
    for (point, expected) in cases.values() do
      let dir = _SubDir(h, root, point)?
      x.seed(dir)?
      let probe = _TestRecoveryProbe(h, dir, point)
      let result = _TestReserve(dir, x.job, f.id(), probe)?
      let reason: String = "checkpoint / storage / " + expected
      match result
      | let err: String => h.assert_eq[String](reason, err, point)
      | let worker: _ReservedWorker =>
        worker.dispose()
        h.fail("ignored " + point)
      else h.fail("unexpected lock at " + point)
      end
      h.assert_true(probe.trace.hit, point)
      let calls = probe.trace.calls
      h.assert_eq[String]("fail", calls(calls.size() - 1)?, point)
      if point == "recover-open" then
        h.assert_true(probe.input is None)
      else
        _CheckRecoveryClose(h, probe)?
      end
      _WorkerLocks(h, dir, false, false)?
      match point
      | "recover-open" | "recover-close" | "recover-clean" =>
        x.verify(dir, 7, 58)?
      | "reserve-write" | "reserve-flush" =>
        f.verify(dir, x.record(7)?, 30, [], x.current)?
      | "reserve-sync" | "reserve-close" | "reserve-rename" =>
        f.verify(dir, x.record(7)?, 30, x.record(8)?, x.current)?
      | "reserve-publish" => x.verify(dir, 8)?
      else x.verify(dir, 7)?
      end
      let retry = _TestRecoveryProbe(h, dir)
      let next = _TestReserve(dir, x.job, f.id(), retry)? as _ReservedWorker
      let n: U64 = if point == "reserve-publish" then 9 else 8 end
      h.assert_eq[String]("a=30 b:3=10 " + n.string(), x.resume(next, n)?)
      next.dispose()
      x.verify(dir, n)?
      h.assert_true(retry.trace.calls.contains("recover-sync"))
    end
    let cancel = _SubDir(h, root, "cancel")?
    x.seed(cancel)?
    let close = _TestRecoveryProbe(h, cancel, "recover-close")
    let opening = x.open(cancel, close) as _OpeningWorker
    h.assert_eq[String](
      "checkpoint / storage / close current failed",
      opening.dispose() as String)
    _CheckRecoveryClose(h, close)?
    _WorkerLocks(h, cancel, false, false)?
    x.verify(cancel, 7, 58)?
