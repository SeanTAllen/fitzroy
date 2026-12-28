use pt = "pony_test"

class \nodoc\ iso _TestActivationCuts is pt.UnitTest
  fun name(): String => "committed/coord/activate/cuts"

  fun apply(h: pt.TestHelper) ? =>
    let app = _CutExample()
    let data = _CutExample.inputs()
    for (i, count) in _CutExample.counts().pairs() do
      let s = _PairFixture.start(app, i, data)?
      let one = s.save(h)?
      let c = _TestPairDisk(h, s.left, 9, 7 where current = one.connector)?
      let l = _TestPairDisk(h, s.right where current = one.listener)?
      let pair = _TestActivation(c, l)?
      let active = _TestResumed(h, pair, 10, s.receipt, one.digest)?
      let run = active.run
      let a: _Driver = s.left.bind_fresh(10) as _Driver iso^
      let b: _Driver = s.right.bind_fresh(10) as _Driver iso^
      let ref_run = _CutRun.bound(a, b)
      for item in data.values() do ref_run.run(item)? as None end
      h.assert_eq[USize](count.usize(), ref_run.transfers.size())
      for item in ["/x"; "/z"].values() do
        ref_run.run(item)? as None
        run.run(item)? as None
      end
      run.check(h, [(6, "\x00x=4"); (7, "\x00z=2")], i.string())?
      run.check(h, ref_run.records.slice(4), i.string())?
      h.assert_eq[USize](2, run.transfers.size())
      for (n, data') in run.transfers.pairs() do
        let seq = n.u64() + 1
        let actual = _Record(data', seq, 5, i == 4, 5, 10)?
        let wire = ref_run.transfers(count.usize() + n)?
        let expected = _Record(wire, count + seq, 5, i == 4, 0, 10)?
        h.assert_eq[U64](5 + seq, actual.frame)
        h.assert_eq[U64](expected.frame, actual.frame)
        h.assert_array_eq[U8](expected.body, actual.body)
        if i == 4 then
          h.assert_eq[String](expected.key as String, actual.key as String)
        end
      end
      active.dispose()
      _TestEpoch.disk(h, c, 10, 10, false)?
      _TestEpoch.disk(h, l, 10, 0, false)?
    end

class \nodoc\ iso _TestActivationActions is pt.UnitTest
  fun name(): String => "committed/coord/activate/actions"

  fun apply(h: pt.TestHelper) ? =>
    let s = _PairFixture.counters()?
    let one = s.save(h)?
    (let run, let meta) = one.resume(h, s)?
    run.run("a")? as None
    let second = _PairSample(s.left, s.right, run, 8, s.receipt, meta)?
    let two = second.save(h)?
    let left = _TestPairDisk(h, s.left, 0)?
    let right = _TestPairDisk(h, s.right, 0)?
    let first = _TestResumed(h, _TestActivation(left, right)?, 1)?
    first.run.run("a")? as None
    first.run.check(h, [(1, "a=1=1")], "first launch")?
    first.dispose()
    _TestEpoch.disk(h, left, 1, 1, false)?
    _TestEpoch.disk(h, right, 1, 0, false)?
    for extra in [false; true].values() do
      let c = _TestPairDisk(h, s.left, 9, 7)?
      let l = _TestPairDisk(h, s.right)?
      if extra then l.add("pair.prepared", one.listener)? end
      let a = _TestPairProbe(h, c)
      let b = _TestPairProbe(h, l)
      let pair = _TestActivation(c, l, a, b)?
      let active = _TestResumed(h, pair, 10)?
      h.assert_eq[USize](0, a.inputs.size())
      h.assert_eq[USize](if extra then 1 else 0 end, b.inputs.size())
      h.assert_eq[Bool](extra, pair.listener.saved.prepared isnt None)
      active.run.run("a")? as None
      active.run.check(h, [(1, "a=1=1")], "fresh")?
      active.dispose()
      if extra then
        _TestEpoch.file(h, l, "pair.prepared", one.listener)?
      end
    end
    _first(h, s, one)?
    for roll in [false; true].values() do
      let file = if roll then two.connector else one.connector end
      let c = _TestPairDisk(h, s.left, 8 where current = file)?
      let l = _TestPairDisk(h, s.right, 8, None, one.listener, two.listener)?
      let a = _TestPairProbe(h, c)
      let b = _TestPairProbe(h, l)
      let pair = _TestActivation(c, l, a, b)?
      let receipt = if roll then second.receipt else s.receipt end
      let digest = if roll then two.digest else one.digest end
      let active = _TestResumed(h, pair, 9, receipt, digest)?
      h.assert_eq[USize](2, a.inputs.size())
      h.assert_eq[USize](3, b.inputs.size())
      let retained = pair.listener.saved.prepared as _PairProof
      h.assert_true(second.receipt.matches(retained.header as _LedgerReceipt))
      active.run.run("a")? as None
      if roll then active.run.check(h, [(5, "a=4=5")], "roll")?
      else active.run.check(h, [(4, "a=3=4")], "discard")?
      end
      active.dispose()
      _TestEpoch.file(h, c, "pair.current", file)?
      _TestEpoch.file(h, l, "pair.current", one.listener)?
      _TestEpoch.file(h, l, "pair.prepared", two.listener)?
    end

  fun _first(h: pt.TestHelper, s: _PairSample, one: _SavedPair) ? =>
    let c = _TestPairDisk(h, s.left where current = one.connector)?
    let l = _TestPairDisk(h, s.right where prepared = one.listener)?
    let active =
      _TestResumed(h, _TestActivation(c, l)?, 8, s.receipt, one.digest)?
    active.run.run("b")? as None
    active.run.check(h, [(4, "b=2=4")], "first roll")?
    active.dispose()
    _TestEpoch.file(h, l, "pair.current", None)?
    _TestEpoch.file(h, l, "pair.prepared", one.listener)?
