use pt = "pony_test"

class \nodoc\ iso _TestCommittedContinuation is pt.UnitTest
  fun name(): String => "checkpoint/committed/continuation"

  fun apply(h: pt.TestHelper) ? =>
    let job = _TestWorkerFixture.spec()?
    _budgets(h, job)?
    _filtered(h)?
    let frames: Array[String] val = ["a,b"; "a,c"; "c,b"; "d"]
    let gen = recover val pt.Generators.u64() end
    h.for_all[U64](gen)(
      {(bits, check) ? =>
        // Repeating "a,b" reuses the second-stage key "a". The key
        // for "b" includes the first-stage count.
        let live: _Driver = job.replay.bind()
        var outputs = _CollectOutputs(check, live, "a,b")?.size()
        var data = bits
        var n = bits >> 61
        while n > 0 do
          let frame = frames((data and 3).usize())?
          outputs = outputs + _CollectOutputs(check, live, frame)?.size()
          data = data >> 2
          n = n - 1
        end
        let f = _TestCommittedFixture
        let token = live.pause() as _DriverPause
        (let d, let p) = f.first(job, token.position, outputs.u64())?
        let out = _CaptureImage
        let entries = 1 + ((bits >> 32).usize() % 4)
        let bytes = 1 + ((bits >> 40).usize() % 64)
        let snapshot =
          _CommittedImage.snapshot(
            job, d, p, live, token, out, entries, bytes) as _Snapshot
        _FinishSnap(check, snapshot)?
        check.assert_true(live.unpause(token))
        let input = _ReadImage(out.data(), 1 + ((bits >> 48).usize() % 17))
        let reading =
          _CommittedImage.restore(job, f.saved()?, input, entries, bytes)
            as _CommittedRestore
        (let restored, _) = f.finish(check, reading, p.receipt)?
        let loaded: _Driver = consume restored
        var frame = "a,b"
        var left: USize = 8
        while left > 0 do
          let expected = _CollectOutputs(check, live, frame)?
          check.assert_array_eq[String](
            expected, _CollectOutputs(check, loaded, frame)?)
          frame = frames((data and 3).usize())?
          data = data >> 2
          left = left - 1
        end
        check.assert_eq[U64](live.completed(), loaded.completed())
      })?

  fun _budgets(h: pt.TestHelper, job: _CommittedSpec) ? =>
    let f = _TestCommittedFixture
    let driver: _Driver = job.replay.bind()
    _CollectOutputs(h, driver, "a,b")?
    _CollectOutputs(h, driver, "a,b")?
    let token = driver.pause() as _DriverPause
    (let d, let p) = f.first(job, 2, 4)?
    // Four entries across two nonempty sections.
    for entries in [as USize: 1; 64].values() do
      let bytes: USize = if entries == 1 then 4096 else 1 end
      let steps: USize = if entries == 1 then 4 else 6 end
      let out = _CaptureImage
      let snap =
        _CommittedImage.snapshot(
          job, d, p, driver, token, out, entries, bytes) as _Snapshot
      h.assert_eq[USize](steps, _FinishSnap(h, snap)?)
      let reading =
        _CommittedImage.restore(
          job, f.saved()?, _ReadImage(out.data()), entries, bytes)
          as _CommittedRestore
      (let restored, let actual) = f.finish(h, reading, p.receipt)?
      h.assert_eq[USize](steps, actual)
      let active: _Driver = consume restored
      h.assert_array_eq[String](
        ["a=30"; "b:3=10"], _CollectOutputs(h, active, "a,b")?)

      let input = _ReadImage(out.data())
      let cancel =
        _CommittedImage.restore(job, f.saved()?, input, entries, bytes)
          as _CommittedRestore
      h.assert_true(cancel.step() is _StepProgress)
      let before = input.reads
      cancel.abort()
      cancel.abort()
      h.assert_eq[String](
        "checkpoint / read / restore aborted",
        cancel.step() as String)
      h.assert_eq[USize](before, input.reads)
    end

  fun _filtered(h: pt.TestHelper) ? =>
    let f = _TestCommittedFixture
    let job = f.job(_CoordApp.filtered_keyed())?
    let driver: _Driver = job.replay.bind()
    h.assert_eq[USize](0, _CollectOutputs(h, driver, "")?.size())
    let token = driver.pause() as _DriverPause
    (let d, let p) = f.first(job, 1, 0)?
    let out = _CaptureImage
    let snap =
      _CommittedImage.snapshot(job, d, p, driver, token, out) as _Snapshot
    _FinishSnap(h, snap)?
    let reading =
      _CommittedImage.restore(job, f.saved()?, _ReadImage(out.data()))
        as _CommittedRestore
    (let restored, _) = f.finish(h, reading, p.receipt)?
    let active: _Driver = consume restored
    h.assert_array_eq[String](["a=10"], _CollectOutputs(h, active, "a")?)
