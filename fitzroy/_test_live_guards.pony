use pt = "pony_test"

class \nodoc\ iso _TestLiveGuards is pt.UnitTest
  fun name(): String => "committed/coord/live/guards"

  fun apply(h: pt.TestHelper) ? =>
    let s = _PairFixture.counters()?
    let d = _TestLiveDisks(h, s)?
    let msg = _CoordPrepared(7, 1, s.save(h)?.digest)
    let f = _TestLivePair
    f.prepare(d.left, s) as String
    f.decide(d.right, s, msg) as String
    f.prepare(d.right, s, 0) as String
    f.prepare(d.right, s, 1, 0) as String
    f.decide(d.left, s, msg, 0) as String
    f.decide(d.left, s, msg, 1, 0) as String
    for stale in
      [ _CoordPrepared(6, 1, msg.digest); _CoordPrepared(7, 2, msg.digest)
        _CoordPrepared(7, 1, []) ].values()
    do
      f.decide(d.left, s, stale) as String
    end
    let wrong = _CoordPrepare(7, 2, s.request.position)
    _PairPublication.prepare(
      d.right,
      s.right,
      s.receiver,
      s.confirmed,
      wrong,
      s.vote,
      s.dest,
      s.right_pause) as String
    d.locked(s)
    h.assert_true(s.source.unpause(s.left_pause))
    h.assert_true(s.dest.unpause(s.right_pause))
    s.source.pause() as _DriverPause
    s.dest.pause() as _DriverPause
    f.prepare(d.right, s) as String
    f.decide(d.left, s, msg) as String
    d.c.check(h)?
    d.l.check(h)?
    d.dispose()
    for point in
      [ "cancel"; "epoch"; "checkpoint"; "pause"; "promote-rename"
        "promote-confirm" ].values()
    do
      try _promotion(h, point)?
      else h.fail("unexpected promotion result at " + point)
      end
    end

  fun _promotion(h: pt.TestHelper, point: String) ? =>
    let s = _PairFixture.counters()?
    let saved = s.save(h)?
    let disk = _TestPairDisk(h, s.right)?
    let io = _LedgerTrace(point)
    let f = _TestLivePair
    let d = f.open(disk.dir, s.right.role, io)?
    let job = f.prepare(d, s) as _PreparingPair
    let p = f.finish(job)? as _PreparedPair
    let good = _CoordCommit(7, 1)
    let msg =
      match point
      | "epoch" => _CoordCommit(6, 1)
      | "checkpoint" => _CoordCommit(7, 2)
      | "cancel" =>
        p.abort()
        good
      | "pause" =>
        h.assert_true(s.dest.unpause(s.right_pause))
        let replacement = s.dest.pause() as _DriverPause
        h.assert_eq[U64](s.right_pause.position, replacement.position)
        good
      else good
      end
    io.calls.clear()
    let closed = "checkpoint / write / preparation closed"
    let expected =
      match point
      | "cancel" => closed
      | "pause" => "checkpoint / write / driver not paused"
      | "promote-rename" => "checkpoint / storage / rename failed"
      | "promote-confirm" => "checkpoint / storage / directory sync failed"
      else "checkpoint / write / commit mismatch"
      end
    h.assert_eq[String](expected, p.promote(msg) as String)
    let trace: Array[String] val =
      match point
      | "promote-rename" => ["fail"]
      | "promote-confirm" => ["promote-rename"; "fail"]
      else []
      end
    h.assert_array_eq[String](trace, io.calls)
    let calls = io.calls.size()
    h.assert_eq[String](closed, p.promote(good) as String)
    h.assert_eq[USize](calls, io.calls.size())
    h.assert_eq[Bool](point.at("promote-"), io.hit)
    h.assert_true(s.dest.paused())
    h.assert_true(disk.open() is _StoreLocked)
    let moved = point == "promote-confirm"
    let data = saved.listener
    _TestEpoch.file(h, disk, "pair.current", if moved then data end)?
    _TestEpoch.file(h, disk, "pair.prepared", if not moved then data end)?
    d.dispose()
    let source = _TestPairDisk(h, s.left where current = saved.connector)?
    let pair = _TestActivation(source, disk)?
    let run = _TestResumed(h, pair, 8, s.receipt, saved.digest)?
    h.assert_eq[String](closed, p.promote(good) as String)
    h.assert_eq[USize](calls, io.calls.size())
    run.dispose()
