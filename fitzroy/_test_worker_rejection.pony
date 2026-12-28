use files = "files"
use pt = "pony_test"

class \nodoc\ iso _TestWorkerRejection is pt.UnitTest
  fun name(): String => "ledger/worker/recovery-rejected"

  fun apply(h: pt.TestHelper) ? =>
    let root = _ReceiverFixture.root(h)?
    let f = _TestWorkerFixture
    let x = _TestWorkerImage()?
    let good = x.current
    let damaged: _Bytes =
      recover val
        let a: Array[U8] = good.clone()
        let last = a.size() - 1
        a(last)? = a(last)? xor 1
        a
      end
    let future = _TestWorkerImage(8)?
    let other = _TestWorkerImage(5, 8, f.other())?
    let wrong = _TestWorkerImage(5, 7)?
    let job = _TestCommittedFixture.job(_CoordApp.two_keyed(), "r2")?
    let different = _TestCommittedFixture.image(job, x.vote)?
    let invalid = "checkpoint / read / invalid checkpoint image"
    let bad_job = "checkpoint / read / incompatible checkpoint description"
    let bad_state =
      "checkpoint / read / stage 3 / CoordAdd2 / state decode failed"
    let suffix = _Join([good; "x"])
    let bad =
      [ ("future", future.current, invalid)
        ("foreign", other.current, invalid)
        ("job", different, bad_job)
        ("state", wrong.current, bad_state)
        ("short", good.trim(0, good.size() - 1), invalid)
        ("digest", damaged, invalid)
        ("extra", suffix, invalid) ]
    for (tag', bytes, reason) in bad.values() do
      let dir = _SubDir(h, root, tag')?
      let record = x.record(7)?
      f.seed(dir, record, 58 where current = bytes, pending = x.pending)?
      for pass in [as USize: 1; 2].values() do
        let probe = _TestRecoveryProbe(h, dir)
        let result = _failure(h, x.open(dir, probe))?
        h.assert_eq[String](reason, result, tag' + pass.string())
        _CheckRecoveryClose(h, probe)?
        if tag' == "state" then
          h.assert_true(probe.trace.calls.contains("recover-step"))
        end
        h.assert_false(probe.trace.calls.contains("recover-clean"))
        f.check(h, dir, record, 58 where current = bytes, pending = x.pending)?
        _WorkerLocks(h, dir, false, false)?
      end
      h.assert_eq[String](reason, _failure(h, x.open(dir))?, tag')
      h.assert_true(f.file(dir, "output.current")?.remove())
      _CoordApp.write_raw(f.file(dir, "output.current")?, good)?
      let recovered = _TestReserve(dir, x.job, f.id())? as _ReservedWorker
      h.assert_eq[String]("a=30 b:3=10 8", x.resume(recovered, 8)?)
      recovered.dispose()
      x.verify(dir, 8)?
    end
    let temp = _SubDir(h, root, "epoch-temp")?
    future.seed(temp, 7, 30)?
    h.assert_eq[String](invalid, _failure(h, x.open(temp))?)
    future.verify(temp, 7, 30)?
    _reads(h, x, root)?

  fun _failure(
    h: pt.TestHelper,
    result: (_OpeningWorker | _StoreLocked | String))
    : String ?
  =>
    match \exhaustive\ result
    | let err: String => err
    | _StoreLocked => error
    | let work: _OpeningWorker =>
      var steps: USize = 0
      while steps < 16 do
        steps = steps + 1
        match \exhaustive\ work.step()
        | _StepProgress => None
        | let err: String => return err
        | let w: _ReservedWorker =>
          w.dispose()
          h.fail("accepted an invalid checkpoint")
          error
        end
      end
      work.dispose()
      error
    end

  fun _reads(h: pt.TestHelper, x: _TestWorkerImage, root: files.FilePath) ? =>
    let dir = _SubDir(h, root, "reads")?
    x.seed(dir)?
    _read_failure(h, x, dir, "", "checkpoint / read / IO failed")?
    _read_failure(
      h,
      x,
      dir,
      "recover-close",
      "checkpoint / storage / close current failed")?

  fun _read_failure(
    h: pt.TestHelper,
    x: _TestWorkerImage,
    dir: files.FilePath,
    point: String,
    reason: String)
    ?
  =>
    let header = _TestRecoveryProbe(h, dir, point)
    header.fail_header = true
    h.assert_eq[String](reason, _failure(h, x.open(dir, header))?)
    h.assert_true((header.input as _TestRecoveryInput).hit)
    h.assert_eq[Bool](point != "", header.trace.hit)
    _CheckRecoveryClose(h, header)?
    _WorkerLocks(h, dir, false, false)?
    x.verify(dir, 7, 58)?
    for eof in [false; true].values() do
      let probe = _TestRecoveryProbe(h, dir, point)
      let opening = x.open(dir, probe) as _OpeningWorker
      let input = probe.input as _TestRecoveryInput
      h.assert_true(opening.step() is _StepProgress)
      input.fail_at = if eof then x.current.size() else input.bytes end
      h.assert_eq[String](reason, _failure(h, opening)?)
      h.assert_true(input.hit)
      h.assert_eq[Bool](point != "", probe.trace.hit)
      h.assert_eq[USize](input.fail_at, input.bytes)
      let reads = input.reads
      h.assert_true(opening.dispose() is None)
      h.assert_eq[String](
        "checkpoint / storage / opening closed", opening.step() as String)
      h.assert_eq[USize](reads, input.reads)
      _CheckRecoveryClose(h, probe)?
      x.verify(dir, 7, 58)?
      _WorkerLocks(h, dir, false, false)?
    end
