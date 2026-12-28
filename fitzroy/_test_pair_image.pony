use pt = "pony_test"

class \nodoc\ iso _TestPairImageCuts is pt.UnitTest
  fun name(): String => "committed/coord/image/cuts"

  fun apply(h: pt.TestHelper) ? =>
    let reference = _CutRun.local(_PairCounters(4), 0)?
    for s in ["a"; "b"; "a"; "b"; "a"].values() do
      reference.run(s)? as None
    end
    let expected: Array[(U64, String)] val = [(4, "b=2=4"); (5, "a=3=5")]
    h.assert_eq[USize](5, reference.records.size())
    for (i, slot_count) in _PairCounters.counts().pairs() do
      let sample = _PairFixture.counters(i)?
      h.assert_eq[USize](slot_count, sample.left.limits.size())
      let images = sample.save(h)?
      (let pair, _) = images.resume(h, sample)?
      pair.run("b")? as None
      pair.run("a")? as None
      pair.check(h, expected, i.string())?
      pair.check(h, reference.records.slice(3), i.string())?
    end

class \nodoc\ iso _TestPairImageFiltered is pt.UnitTest
  fun name(): String => "committed/coord/image/filtered"

  fun apply(h: pt.TestHelper) ? =>
    let app = _CutExample()
    for (i, transfers) in _CutExample.counts().pairs() do
      let sample = _PairFixture.start(app, i, _CutExample.inputs())?
      h.assert_eq[U64](4, sample.receipt.count)
      h.assert_eq[U64](5, sample.request.position)
      h.assert_eq[U64](transfers, sample.right_pause.position)
      let images = sample.save(h)?
      (let run, let prior) = images.resume(h, sample)?
      run.run("/")? as None
      h.assert_eq[USize](0, run.records.size())
      let next =
        _PairSample(sample.left, sample.right, run, 8, sample.receipt, prior)?
      h.assert_eq[U64](0, next.receipt.count)
      h.assert_eq[U64](6, next.request.position)
      if i >= 2 then
        h.assert_eq[U64](0, next.right_pause.position)
        h.assert_eq[U64](5, next.dest.original_frame())
      end
      let saved = next.save(h)?
      (let again, _) = saved.resume(h, next)?
      again.run("/x")? as None
      again.check(h, [(7, "\x00x=4")], i.string())?
      if i == 3 then
        (let probe, _) = saved.resume(h, next)?
        let dest = probe.listener as _Driver
        let send = _Transfer.for_epoch(9)?
        let stale = _CutExample.unpack(send(["x"], 6) as Array[ByteSeq] val)?
        h.assert_eq[String](
          "peer / invalid transfer / stage 2 result",
          dest.start(stale) as String)
        h.assert_eq[U64](0, dest.completed())
      end
    end
    let fresh = _PairFixture.start(app, 3, ["/"])?
    h.assert_eq[U64](0, fresh.right_pause.position)
    (let resumed, _) = fresh.save(h)?.resume(h, fresh)?
    resumed.run("/x")? as None
    resumed.check(h, [(2, "")], "empty first interval")?
