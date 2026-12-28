use pt = "pony_test"

class \nodoc\ iso _TestLivePublication is pt.UnitTest
  fun name(): String => "committed/coord/live/publication"

  fun apply(h: pt.TestHelper) =>
    for i in _CutExample.counts().keys() do
      try _twice(h, i)?
      else h.fail("publication failed at cut " + i.string())
      end
    end

  fun _twice(h: pt.TestHelper, i: USize) ? =>
    let first = _PairFixture.start(_CutExample(), i, _CutExample.inputs())?
    let d = _TestLiveDisks(h, first)?
    let one = first.save(h)?
    (let spent, let choice) = d.publish(first, one)?
    h.assert_eq[U64](4, first.receipt.count)
    h.assert_true(first.source.unpause(first.left_pause))
    h.assert_true(first.dest.unpause(first.right_pause))
    let run = _CutRun.bound(first.source, first.dest)
    let frame = first.dest.original_frame()
    run.run("/")? as None
    let second =
      _PairSample(first.left, first.right, run, 7, first.receipt, choice.meta)?
    h.assert_eq[U64](6, second.request.position)
    h.assert_eq[U64](0, second.receipt.count)
    h.assert_array_eq[U8](first.receipt.digest, second.receipt.previous)
    if i >= 2 then
      h.assert_eq[U64](frame, second.dest.original_frame())
      h.assert_eq[U64](first.right_pause.position, second.right_pause.position)
    end
    let two = second.save(h)?
    d.publish(second, two, spent)?
    d.dispose()
    let pair = _TestActivation(d.c, d.l)?
    let live = _TestResumed(h, pair, 8, second.receipt, two.digest)?
    h.assert_eq[U64](6, live.run.source.completed())
    h.assert_eq[U64](6, (live.run.listener as _Driver).original_frame())
    live.run.run("/x")? as None
    live.run.check(h, [(7, "\x00x=4")], i.string())?
    live.dispose()
