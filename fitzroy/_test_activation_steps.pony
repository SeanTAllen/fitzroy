use pt = "pony_test"

class \nodoc\ iso _TestActivationSteps is pt.UnitTest
  fun name(): String => "committed/coord/activate/steps"

  fun apply(h: pt.TestHelper) ? =>
    let s = _PairFixture.counters()?
    let one = s.save(h)?
    let image = _TestLargePair(s.left, one.digest)?
    for entries in [as USize: 1; 64].values() do
      let c = _TestPairDisk(h, s.left where current = image)?
      let l = _TestPairDisk(h, s.right where current = one.listener)?
      let probe = _TestPairProbe(h, c)
      let pair = _TestActivation(c, l, probe)?
      let bytes: USize = if entries == 1 then 262_144 else 1 end
      let job = pair.connector.activate(entries, bytes) as _ActivatingPair
      let input = probe.inputs(1)?
      let first = image.size() - 32 - (2 * 17)
      if bytes == 1 then
        job.step() as _StepProgress
        h.assert_eq[USize](first - _TestLargePair.key_size() - 16, input.bytes)
      end
      for offset in [first; first + 17].values() do
        job.step() as _StepProgress
        h.assert_eq[USize](offset, input.bytes)
        h.assert_eq[USize](1, probe.closes)
        h.assert_true(c.open() is _StoreLocked)
      end
      let done = job.step() as _RestoredConnector
      h.assert_eq[USize](image.size(), input.bytes)
      h.assert_eq[USize](2, probe.closes)
      done.dispose()
      pair.dispose()
      _TestEpoch.disk(h, c, 8, 8, false)?
    end
    _listener(h)?
    _cancel_fresh(h, s)?
    for fresh in [false; true].values() do
      _zero(h, s, one, fresh)?
    end
    for progress in [false; true].values() do
      _cancel(h, s, one, progress)?
    end

  fun _listener(h: pt.TestHelper) ? =>
    let s = _PairFixture.counters(0)?
    let one = s.save(h)?
    // Two one-byte keys in the first section and "other" in the second.
    let size = one.listener.size()
    let second = size - 32 - 21
    let first = second - 8 - (2 * 17)
    for entries in [as USize: 1; 64].values() do
      let c = _TestPairDisk(h, s.left where current = one.connector)?
      let l = _TestPairDisk(h, s.right where prepared = one.listener)?
      let probe = _TestPairProbe(h, l)
      let pair = _TestActivation(c, l, None, probe)?
      let bytes: USize = if entries == 1 then 262_144 else 1 end
      let job = pair.listener.activate(entries, bytes) as _ActivatingPair
      let input = probe.inputs(1)?
      let offsets: Array[USize] =
        if bytes == 1 then [first; first + 17; first + 34; second]
        else [first + 17; first + 34]
        end
      for offset in offsets.values() do
        job.step() as _StepProgress
        h.assert_eq[USize](offset, input.bytes)
        h.assert_eq[USize](1, probe.closes)
        h.assert_true(l.open() is _StoreLocked)
      end
      let done = job.step() as _RestoredListener
      h.assert_eq[USize](size, input.bytes)
      h.assert_eq[USize](2, probe.closes)
      done.dispose()
      pair.dispose()
      _TestEpoch.disk(h, l, 8, 0, false)?
    end

  fun _cancel_fresh(h: pt.TestHelper, s: _PairSample) ? =>
    let c = _TestPairDisk(h, s.left, 0)?
    let l = _TestPairDisk(h, s.right, 0)?
    let left = _TestPairProbe(h, c)
    let right = _TestPairProbe(h, l)
    let pair = _TestActivation(c, l, left, right)?
    let a = pair.connector.activate() as _ActivatingPair
    let b = pair.listener.activate() as _ActivatingPair
    for job in [a; b].values() do
      job.dispose() as None
      job.dispose() as None
      job.step() as String
    end
    h.assert_eq[USize](0, left.inputs.size())
    h.assert_eq[USize](0, right.inputs.size())
    _TestEpoch.disk(h, c, 1, 1, false)?
    _TestEpoch.disk(h, l, 1, 0, false)?

  fun _zero(h: pt.TestHelper, s: _PairSample, one: _SavedPair, fresh: Bool) ? =>
    for entries in [as USize: 0; 1].values() do
      let bytes: USize = 1 - entries
      let c = _TestPairDisk(h, s.left)?
      let l = _TestPairDisk(h, s.right)?
      if not fresh then
        c.add("pair.current", one.connector)?
        l.add("pair.current", one.listener)?
      end
      let pair = _TestActivation(c, l)?
      let err = "checkpoint / read / invalid budget"
      h.assert_eq[String](
        err, pair.connector.activate(entries, bytes) as String)
      h.assert_eq[String](err, pair.listener.activate(entries, bytes) as String)
      _TestEpoch.disk(h, c, 8, 8, false)?
      _TestEpoch.disk(h, l, 8, 0, false)?
      pair.connector.activate() as String
      pair.listener.activate() as String
    end

  fun _cancel(h: pt.TestHelper, s: _PairSample, one: _SavedPair, step: Bool)
    ?
  =>
    for point in [""; "recover-close"].values() do
      let c = _TestPairDisk(h, s.left where current = one.connector)?
      let l = _TestPairDisk(h, s.right where prepared = one.listener)?
      let left = _TestPairProbe(h, c, 1 where point = point)
      let right = _TestPairProbe(h, l, 1 where point = point)
      let pair = _TestActivation(c, l, left, right)?
      let a = pair.connector.activate(1, 1) as _ActivatingPair
      let b = pair.listener.activate(1, 1) as _ActivatingPair
      for job in [a; b].values() do
        if step then job.step() as _StepProgress end
        let closed = job.dispose()
        if point == "" then
          h.assert_true(closed is None)
        else
          h.assert_eq[String](
            "checkpoint / storage / close pair image failed", closed as String)
        end
        job.step() as String
        job.dispose() as None
      end
      for probe in [left; right].values() do
        h.assert_eq[USize](2, probe.closes)
        h.assert_eq[Bool](point != "", probe.trace.hit)
      end
      _TestEpoch.disk(h, c, 8, 8, false)?
      _TestEpoch.disk(h, l, 8, 0, false)?
      _TestEpoch.file(h, l, "pair.prepared", one.listener)?
    end
