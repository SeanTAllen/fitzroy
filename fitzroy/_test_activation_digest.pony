use pt = "pony_test"

class \nodoc\ iso _TestActivationDigest is pt.UnitTest
  fun name(): String => "committed/coord/activate/digest"

  fun apply(h: pt.TestHelper) ? =>
    let s = _PairFixture.start(_PairCounters(), 3, ["a"])?
    let one = s.save(h)?
    let c = _other(one.connector)?
    let l = _other(one.listener)?
    let sum = _PairBytes.digest(l)
    let alternate = _PairBytes.connector(s.left, sum)?
    for connector in [true; false].values() do
      let files =
        if connector then _SavedPair(c, one.listener, one.digest)
        else _SavedPair(alternate, l, sum)
        end
      (let run, _) = files.resume(h, s)?
      run.run("a")? as None
      let value = if connector then "a=8=2" else "a=2=8" end
      run.check(h, [(2, value)], "alternate")?
    end
    _swap(h, s, one, c, true, false)?
    _swap(h, s, one, l, false, false)?
    _swap(h, s, one, l, false, true)?

  // Keep the entire header. Change the only counter and update the trailer.
  fun _other(image: _Bytes): _Bytes ? =>
    let data = image.trim(0, image.size() - 32)
    let changed = recover iso data.clone() end
    if changed.update(changed.size() - 1, 7)? != 1 then error end
    _TestCommittedFixture.checksum(consume changed)?

  fun _swap(
    h: pt.TestHelper,
    s: _PairSample,
    one: _SavedPair,
    other: _Bytes,
    connector: Bool,
    roll: Bool)
    ?
  =>
    let c = _TestPairDisk(h, s.left where current = one.connector)?
    let l = _TestPairDisk(h, s.right)?
    let file = if roll then "pair.prepared" else "pair.current" end
    l.add(file, one.listener)?
    let disk = if connector then c else l end
    let probe = _TestPairProbe(h, disk)
    let pair =
      _TestActivation(
        c,
        l,
        if connector then probe end,
        if not connector then probe end)?
    let path = _TestWorkerFixture.file(disk.dir, file)?
    _CoordApp.write_raw(path, other)?
    let reading =
      if connector then pair.connector.activate()
      else pair.listener.activate()
      end
    h.assert_eq[String](
      "checkpoint / read / digest mismatch", _TestActivate(reading)? as String)
    h.assert_eq[USize](2, probe.closes)
    h.assert_eq[USize](other.size(), probe.inputs(1)?.bytes)
    _WorkerLocks(h, disk.dir, false, false, "pair.lock")?
    pair.dispose()
