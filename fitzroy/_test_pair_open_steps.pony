use pt = "pony_test"

class \nodoc\ iso _TestPairOpenSteps is pt.UnitTest
  fun name(): String => "committed/coord/open/steps"

  fun apply(h: pt.TestHelper) ? =>
    let p = _PairFixture.counters()?
    let saved = p.save(h)?
    let w = _PairBytes.prefix(p.left, 1, 3)
    w.write(saved.digest)
    w.u64_be(3)
    let big = _LedgerFixture.bytes(97, 65_537)
    for key in [big; "b".array(); "c".array()].values() do
      w.u32_be(key.size().u32())
      w.u32_be(8)
      w.write(key)
      w.u64_be(1)
    end
    let image = _TestCommittedFixture.checksum(_Join(w.done()))?
    let d = _TestPairDisk(h, p.left where current = image)?
    // Each small entry takes 17 bytes. The last turn also reads the trailer.
    let first = image.size() - 32 - (2 * 17)
    let section = first - big.size() - 16
    for entries in [as USize: 1; 64].values() do
      let bytes: USize = if entries == 1 then 262_144 else 1 end
      let probe = _TestPairProbe(h, d)
      let job = d.open(probe, entries, bytes) as _OpeningPair
      if bytes == 1 then
        job.step() as _StepProgress
        h.assert_eq[USize](section, probe.inputs(0)?.bytes)
      end
      for end_at in [first; first + 17].values() do
        job.step() as _StepProgress
        h.assert_eq[USize](end_at, probe.inputs(0)?.bytes)
        h.assert_eq[USize](0, probe.closes)
      end
      let store = job.step() as _VerifiedPairStore
      let proof = store.current as _PairProof
      h.assert_array_eq[U8](_PairBytes.digest(image), proof.digest)
      h.assert_eq[USize](image.size(), probe.inputs(0)?.bytes)
      store.dispose()
      d.released(h)?
    end
    _empty(h)?

  fun _empty(h: pt.TestHelper) ? =>
    let p = _PairFixture.counters(6)?
    let first = p.save(h)?
    (let run, let meta) = first.resume(h, p)?
    run.run("b")? as None
    let second = _PairSample(p.left, p.right, run, 8, p.receipt, meta)?
    let next = second.save(h)?
    let d =
      _TestPairDisk(
        h,
        p.right,
        8
        where current = first.listener, prepared = next.listener)?
    let probe = _TestPairProbe(h, d)
    let job = d.open(probe) as _OpeningPair
    job.step() as _StepProgress
    h.assert_eq[USize](1, probe.inputs.size())
    h.assert_eq[USize](1, probe.closes)
    (job.step() as _VerifiedPairStore).dispose()
    h.assert_eq[USize](2, probe.closes)
    d.released(h)?
