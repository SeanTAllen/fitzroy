use pt = "pony_test"

class \nodoc\ iso _TestPairOpenIO is pt.UnitTest
  fun name(): String => "committed/coord/open/io"

  fun apply(h: pt.TestHelper) ? =>
    let first = _PairFixture.counters(0)?
    let one = first.save(h)?
    (let run, let meta) = one.resume(h, first)?
    run.run("c")? as None
    let second =
      _PairSample(first.left, first.right, run, 8, first.receipt, meta)?
    let two = second.save(h)?
    let right =
      _TestPairDisk(
        h,
        first.right,
        8
        where current = one.listener, prepared = two.listener)?
    let left = _TestPairDisk(h, first.left where current = one.connector)?
    let truncated = one.listener.trim(0, one.listener.size() - 1)
    let broken =
      _TestPairDisk(
        h,
        first.right,
        8
        where current = truncated, prepared = two.listener)?
    let probe = _TestPairProbe(h, broken)
    h.assert_eq[String](_PairBytes.invalid(), broken.run(probe)? as String)
    h.assert_eq[USize](1, probe.inputs.size())
    h.assert_eq[USize](1, probe.closes)
    h.assert_eq[USize](truncated.size(), probe.inputs(0)?.bytes)
    broken.released(h)?
    for spec in [first.left; first.right].values() do
      let short = _TestPairDisk(h, spec where current = "FZ".array())?
      let close = _TestPairProbe(h, short where point = "recover-close")
      h.assert_eq[String](
        "checkpoint / storage / close pair image failed",
        short.run(close)? as String)
      h.assert_true(close.trace.hit)
      h.assert_eq[USize](1, close.closes)
      short.released(h)?
    end
    _faults(h, left, 1)?
    _faults(h, right, 2)?
    _cancel(h, right)?
    _ownership(h, right)?

  fun _faults(h: pt.TestHelper, d: _TestPairDisk, count: USize) ? =>
    for point in ["open"; "read"; "eof"; "read-close"].values() do
      let err = _TestPairProbe(h, d where point = point)
      let op = if point == "read-close" then "close" else "read" end
      h.assert_eq[String](
        "checkpoint / storage / pair epoch " + op + " failed",
        d.open(err) as String)
      h.assert_true(err.trace.hit)
      h.assert_eq[USize](0, err.inputs.size())
      d.released(h)?
      (d.run()? as _VerifiedPairStore).dispose()
    end
    let good = _TestPairProbe(h, d)
    (d.run(good)? as _VerifiedPairStore).dispose()
    h.assert_eq[USize](count, good.inputs.size())
    h.assert_eq[USize](count, good.closes)
    for (i, file) in good.inputs.pairs() do
      h.assert_true(file.offsets.size() > 1)
      h.assert_eq[USize](file.bytes, file.offsets(file.offsets.size() - 1)?)
      for offset in file.offsets.values() do
        let bad = _TestPairProbe(h, d, i, offset)
        h.assert_eq[String](
          "checkpoint / read / IO failed", d.run(bad)? as String)
        h.assert_true(bad.inputs(i)?.hit)
        h.assert_eq[USize](i + 1, bad.inputs.size())
        h.assert_eq[USize](i + 1, bad.closes)
        d.released(h)?
      end
      for point in ["recover-open"; "recover-close"].values() do
        let bad = _TestPairProbe(h, d, i where point = point)
        let op = if point == "recover-open" then "open" else "close" end
        let expected = if point == "recover-open" then i else i + 1 end
        h.assert_eq[String](
          "checkpoint / storage / " + op + " pair image failed",
          d.run(bad)? as String)
        h.assert_true(bad.trace.hit)
        h.assert_eq[USize](expected, bad.inputs.size())
        h.assert_eq[USize](expected, bad.closes)
        d.released(h)?
      end
    end
    (d.run()? as _VerifiedPairStore).dispose()
    d.released(h)?

  fun _cancel(h: pt.TestHelper, d: _TestPairDisk) ? =>
    for i in [as USize: 0; 1].values() do
      for point in [""; "recover-close"].values() do
        let probe = _TestPairProbe(h, d, i where point = point)
        let job = d.open(probe, 1, 1) as _OpeningPair
        var left: USize = 32
        while (probe.inputs.size() <= i) and (left > 0) do
          job.step() as _StepProgress
          left = left - 1
        end
        h.assert_eq[USize](i + 1, probe.inputs.size())
        h.assert_eq[USize](i, probe.closes)
        h.assert_true(d.open() is _StoreLocked)
        let result = job.dispose()
        if point.size() == 0 then h.assert_true(result is None)
        else
          h.assert_true(probe.trace.hit)
          h.assert_eq[String](
            "checkpoint / storage / close pair image failed", result as String)
        end
        _closed(h, job)?
        h.assert_eq[USize](i + 1, probe.closes)
        d.released(h)?
      end
    end
    let between = _TestPairProbe(h, d)
    let job = d.open(between) as _OpeningPair
    job.step() as _StepProgress
    h.assert_eq[USize](1, between.closes)
    _closed(h, job)?
    h.assert_eq[USize](1, between.inputs.size())
    d.released(h)?

  fun _closed(h: pt.TestHelper, job: _OpeningPair) ? =>
    h.assert_true(job.dispose() is None)
    h.assert_eq[String](
      "checkpoint / storage / opening closed", job.step() as String)

  fun _ownership(h: pt.TestHelper, d: _TestPairDisk) ? =>
    let job = d.open() as _OpeningPair
    h.assert_true(d.open() is _StoreLocked)
    job.step() as _StepProgress
    h.assert_true(d.open() is _StoreLocked)
    let store = job.step() as _VerifiedPairStore
    _closed(h, job)?
    h.assert_true(d.open() is _StoreLocked)
    store.dispose()
    let newer = d.open() as _OpeningPair
    store.dispose()
    h.assert_true(d.open() is _StoreLocked)
    _closed(h, newer)?
    d.released(h)?
