use files = "files"
use pt = "pony_test"

class \nodoc\ iso _TestWorkerRecovery is pt.UnitTest
  fun name(): String => "ledger/worker/recovery"

  fun apply(h: pt.TestHelper) ? =>
    let root = _ReceiverFixture.root(h)?
    let f = _TestWorkerFixture
    let job = _TestCommittedFixture.plain()?
    let b = job.binding(f.id())?
    let r = _LedgerFixture.first(b, 1)
    let current = _TestCommittedFixture.image(job, r)?
    let later = _TestCommittedFixture.image(job, _LedgerFixture.second(b))?
    let max = U64.max_value()
    for n in [as U64: 0; 1; max - 1; max].values() do
      let data = f.bytes(job, f.id(), n)?
      for mask in [as USize: 10; 14; 26; 30; 42; 46; 58; 62].values() do
        let name' = n.string() + "-" + mask.string()
        let dir = _SubDir(h, root, consume name')?
        let committed = (mask and 16) != 0
        let pending = (mask and 32) != 0
        let temp = (mask and 4) != 0
        f.seed(dir, data, mask where current = current, pending = later)?
        if committed or pending then
          _CommittedStorage.init(dir, job, f.gen()) as String
          f.check(h, dir, data, mask where current = current, pending = later)?
        end
        let result = _TestReserve(dir, job, f.id())?
        if (n == max) or (pending and temp) or
          ((n == 0) and (pending or committed))
        then
          f.reject(result)?
          f.check(h, dir, data, mask where current = current, pending = later)?
        else
          let w = result as _ReservedWorker
          let decision = w.decision
          h.assert_true(decision.binding.matches(b))
          h.assert_eq[U64](n + 1, decision.session)
          if committed then
            h.assert_true(r.matches(decision.receipt as _LedgerReceipt))
            h.assert_eq[U64](10, w.driver.completed())
          else
            h.assert_true(decision.receipt is None)
            h.assert_eq[U64](0, w.driver.completed())
          end
          w.dispose()
          let saved = f.bytes(job, f.id(), n + 1)?
          let want: USize = if committed then 26 else 10 end
          f.check(h, dir, saved, want where current = current)?
        end
      end
    end
    _invalid(h, root)?
    _filtered(h, root)?

  fun _invalid(h: pt.TestHelper, root: files.FilePath) ? =>
    let f = _TestWorkerFixture
    let x = _TestWorkerImage()?
    let data = x.record(7)?
    for mask in [as USize: 24; 18; 59; 11; 31; 57].values() do
      let dir = _SubDir(h, root, "bad-" + mask.string())?
      x.seed(dir, 7, mask)?
      f.reject(_TestReserve(dir, x.job, f.id())?)?
      x.verify(dir, 7, mask)?
    end
    for name' in ["output.current"; "output.pending"].values() do
      let dir = _SubDir(h, root, name')?
      x.seed(dir, 7, 10)?
      let path = f.file(dir, name')?
      h.assert_true(path.mkdir())
      f.reject(_TestReserve(dir, x.job, f.id())?)?
      h.assert_true(files.FileInfo(path)?.directory)
      h.assert_true(path.remove())
      x.verify(dir, 7, 10)?
    end
    let oversized = _SubDir(h, root, "oversized")?
    let temp = _LedgerFixture.bytes(1, 94)
    f.seed(oversized, data, 30, temp, x.current)?
    f.reject(_TestReserve(oversized, x.job, f.id())?)?
    f.check(h, oversized, data, 30, temp, x.current)?
    let d = _SubDir(h, root, "partial")?
    x.seed(d)?
    for ops in [_LedgerTrace("entry", 4); _LedgerTrace("list-close")].values()
    do
      f.reject(_TestReserve(d, x.job, f.id(), ops)?)?
      h.assert_true(ops.hit)
      x.verify(d, 7, 58)?
    end

  fun _filtered(h: pt.TestHelper, root: files.FilePath) ? =>
    let f = _TestWorkerFixture
    let c = _TestCommittedFixture
    let job = c.job(_CoordApp.filtered_keyed())?
    (_, let p) = c.first(job, 1, 0)?
    let bytes = c.image(job, p.receipt, _LedgerFixture.bytes(0, 8))?
    let dir = _SubDir(h, root, "filtered")?
    f.seed(dir, f.bytes(job, f.id(), 7)?, 26 where current = bytes)?
    let w = _TestReserve(dir, job, f.id())? as _ReservedWorker
    h.assert_true(p.receipt.matches(w.decision.receipt as _LedgerReceipt))
    h.assert_eq[U64](1, w.driver.completed())
    h.assert_array_eq[String](["a=10"], _CollectOutputs(h, w.driver, "a")?)
    w.dispose()
