use pt = "pony_test"

class \nodoc\ iso _TestActivationIO is pt.UnitTest
  fun name(): String => "committed/coord/activate/io"

  fun apply(h: pt.TestHelper) ? =>
    let s = _PairFixture.counters()?
    let one = s.save(h)?
    for left in [true; false].values() do
      let file = if left then one.connector else one.listener end
      for offset in [as USize: 0; file.size() - 32; file.size()].values() do
        _fault(h, s, one, left, "", offset)?
      end
      for point in ["recover-open"; "recover-close"].values() do
        _fault(h, s, one, left, point)?
      end
      _fault(h, s, one, left, "recover-close", 0)?
      _fault(h, s, one, left, "recover-close", file.size())?
    end

  fun _fault(
    h: pt.TestHelper,
    s: _PairSample,
    one: _SavedPair,
    left: Bool,
    point: String,
    offset: USize = USize.max_value())
    ?
  =>
    let c = _TestPairDisk(h, s.left where current = one.connector)?
    let l = _TestPairDisk(h, s.right where current = one.listener)?
    let bad = if left then c else l end
    let other = if left then l else c end
    let probe = _TestPairProbe(h, bad, 1, offset, point)
    let a = if left then probe end
    let b = if not left then probe end
    let pair = _TestActivation(c, l, a, b)?
    let peer =
      if left then _TestActivate(pair.listener.activate())? as _RestoredListener
      else _TestActivate(pair.connector.activate())? as _RestoredConnector
      end
    let job =
      if left then pair.connector.activate() else pair.listener.activate() end
    let expected =
      match point
      | "recover-open" => "checkpoint / storage / open pair image failed"
      | "recover-close" => "checkpoint / storage / close pair image failed"
      else "checkpoint / read / IO failed"
      end
    h.assert_eq[String](expected, _TestActivate(job)? as String)
    if offset != USize.max_value() then h.assert_true(probe.inputs(1)?.hit) end
    h.assert_eq[Bool](point != "", probe.trace.hit)
    let count: USize = if point == "recover-open" then 1 else 2 end
    h.assert_eq[USize](count, probe.inputs.size())
    h.assert_eq[USize](count, probe.closes)
    _WorkerLocks(h, bad.dir, false, false, "pair.lock")?
    _WorkerLocks(h, other.dir, false, true, "pair.lock")?
    peer.dispose()
    try
      peer.take()?
      h.fail("handoff after disposal")
    end
    _TestEpoch.file(h, c, "pair.current", one.connector)?
    _TestEpoch.file(h, l, "pair.current", one.listener)?
    let retry = _TestActivation(c, l)?
    let active = _TestResumed(h, retry, 9, s.receipt, one.digest)?
    active.dispose()
