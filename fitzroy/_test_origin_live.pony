use pt = "pony_test"

class \nodoc\ iso _TestOriginLive is pt.UnitTest
  fun name(): String => "committed/coord/origin/live"

  fun apply(h: pt.TestHelper) ? =>
    _resume(h)?
    for (i, count) in _CutExample.counts().pairs() do
      try
        let f = _TestOrigin(h, i)?
        try
          f.connect()?
          f.first()?
          h.assert_eq[U64](count, f.sequence)
          f.checkpoint(true)?
          f.input("/")?
          f.checkpoint()?
          f.input("/x")?
          f.checkpoint()?
          f.drain()?
          _TestPairVisible.check(f.d.client, 7, 8, 8)?
        else error
        then f.dispose()
        end
      else h.fail("origin at cut " + i.string())
      end
    end

  fun _resume(h: pt.TestHelper) ? =>
    let f = _TestOrigin(h, 6)?
    try
      f.connect()?
      let s = f.s
      let grant = s.current()?
      f.owner.record(h, grant, "/xy".array())
      s.step()?
      h.assert_true(s.task isnt None)
      h.assert_true(s.turn is grant)
      h.assert_eq[USize](0, s.sent.size())
      f.tick()?
      s.step()?
      h.assert_true(s.task is None)
      h.assert_eq[USize](1, s.sent.size())
      f.request()? as _CoordData
      h.assert_eq[USize](0, s.completions)
    else error
    then f.dispose()
    end

class \nodoc\ iso _TestOriginRestart is pt.UnitTest
  fun name(): String => "committed/coord/origin/restart"

  fun apply(h: pt.TestHelper) ? =>
    for published in [false; true].values() do
      let f = _TestOrigin(h, 6)?
      try
        f.connect()?
        f.first()?
        f.prepare()?
        if published then f.publish()? end
        f.owner.closed()
        f.owner.settled(h, "cancelled")
        h.assert_eq[USize](0, f.s.commits)
        h.assert_eq[String](
          "peer / connection lost", f.result()?.failure as String)
      else error
      then f.dispose()
      end
      let g = _TestOrigin(h where prior = f.roots)?
      try
        let pos: U64 = if published then 5 else 0 end
        let epoch: U64 = if published then 8 else 9 end
        g.connect(pos, published)?
        _TestPairVisible.check(g.d.client, pos, epoch, 9)?
        if not published then
          g.first()?
          g.checkpoint()?
        end
        g.input("/x")?
        g.checkpoint()?
        g.drain()?
        _TestPairVisible.check(g.d.client, 6, epoch, 9)?
      else error
      then g.dispose()
      end
    end
