use pt = "pony_test"

class \nodoc\ iso _TestLiveSteps is pt.UnitTest
  fun name(): String => "committed/coord/live/steps"

  fun apply(h: pt.TestHelper) ? =>
    for role in [_CoordConnectorRole; _CoordListenerRole].values() do
      let cut: USize = if role is _CoordConnectorRole then 3 else 0 end
      let s = _PairFixture.counters(cut)?
      let image = s.save(h)?
      let tight = _steps(h, s, role, image, 1, 262_144)?
      let small = _steps(h, s, role, image, 64, 1)?
      let full = _steps(h, s, role, image, 64, 262_144)?
      h.assert_eq[USize](0, full)
      h.assert_true(tight > full)
      h.assert_true(small > tight)
      let big: String = "a".repeat_str(65_537)
      let sample = _PairFixture.start(_PairCounters(), cut, [big])?
      _large(h, role, sample)?
    end

  fun _steps(
    h: pt.TestHelper,
    s: _PairSample,
    role: _CoordRole,
    image: _SavedPair,
    entries: USize,
    bytes: USize)
    : USize ?
  =>
    let f = _TestLivePair
    let msg = _CoordPrepared(7, 1, image.digest)
    let left = role is _CoordConnectorRole
    let disk = _TestPairDisk(h, if left then s.left else s.right end)?
    let d = f.open(disk.dir, role)?
    let out = _CaptureImage
    let reference =
      if left then s.decide(out, msg.digest, entries, bytes) as _Snapshot
      else s.prepare(out, entries, bytes) as _Snapshot
      end
    let job =
      if left then f.decide(d, s, msg, entries, bytes) as _DecidingPair
      else f.prepare(d, s, entries, bytes) as _PreparingPair
      end
    var turns: USize = 0
    while reference.step() is _StepProgress do
      h.assert_true(f.step(job) is _StepProgress)
      h.assert_true(disk.open() is _StoreLocked)
      turns = turns + 1
      if turns > 20 then error end
    end
    h.assert_true(reference.digest() isnt None)
    if left then f.step(job) as _DecidedPair
    else (f.step(job) as _PreparedPair).abort()
    end
    let filename = if left then "pair.current" else "pair.prepared" end
    _TestEpoch.file(h, disk, filename, out.data())?
    d.dispose()
    turns

  fun _large(h: pt.TestHelper, role: _CoordRole, s: _PairSample) ? =>
    let f = _TestLivePair
    let left = role is _CoordConnectorRole
    let disk = _TestPairDisk(h, if left then s.left else s.right end)?
    let prefix = if left then "decide-" else "prepare-" end
    let io = _TestPublishProbe(h, disk.dir, "", prefix, "pair.lock")
    io.limits = [0]
    let d = f.open(disk.dir, role, io)?
    let msg = _CoordPrepared(7, 1, s.save(h)?.digest)
    let job =
      if left then f.decide(d, s, msg) as _DecidingPair
      else f.prepare(d, s) as _PreparingPair
      end
    f.step(job) as _StepProgress
    let err = f.step(job) as String
    h.assert_eq[String]("checkpoint / write / IO failed", err)
    h.assert_eq[USize](1, io.closes)
    h.assert_eq[USize](1, (io.writer as _ScriptedRawWriter).calls)
    h.assert_array_eq[String](["create"; "write"; "step"; "close"], io.done)
    h.assert_true(s.source.is_paused(s.left_pause))
    h.assert_true(s.dest.is_paused(s.right_pause))
    h.assert_true(disk.open() is _StoreLocked)
    d.dispose()
