use pt = "pony_test"

class \nodoc\ iso _TestPairRestore is pt.UnitTest
  fun name(): String => "committed/coord/restore"

  fun apply(h: pt.TestHelper) ? =>
    let counts = _PairCounters.counts()
    for limit in [as USize: 4; 8].values() do
      let app = _PairCounters(limit)
      for (index, split) in counts.pairs() do
        let left = _PairContract(app, _CoordConnectorRole, index)?
        let right = _PairContract(app, _CoordListenerRole, index)?
        h.assert_eq[USize](index, left.cut_index)
        h.assert_eq[USize](index, right.cut_index)
        h.assert_true(left.role is _CoordConnectorRole)
        h.assert_true(right.role is _CoordListenerRole)
        let a = _restore(h, left, 0, split, limit)?
        let b = _restore(h, right, split, 2 - split, limit)?
        let run = _CutRun.bound(a, b)
        run.run("a")? as None
        run.check(h, [(41, "a=8=14")], index.string())?
        let key = (index == 2) or (index == 4)
        let record = _Record(run.transfers(0)?, 1, 40, key, 40, 17)?
        h.assert_eq[U64](41, record.frame)
        let fresh = _CutRun.bound(_fresh(h, left)?, _fresh(h, right)?)
        fresh.run("a")? as None
        fresh.check(h, [(1, "a=1=1")], index.string())?
      end
    end

  fun _restore(
    h: pt.TestHelper,
    spec: _CommittedCoordSpec,
    offset: USize,
    count: USize,
    second_limit: USize)
    : _Driver ?
  =>
    h.assert_true(spec.one_per_frame)
    h.assert_eq[USize](count, spec.limits.size())
    let driver: _Driver = spec._bind_restore(17, 40)?
    _check(h, driver, spec, 17)?
    let binding = driver._checkpoint_binding() as _CheckpointBinding box
    h.assert_eq[USize](count, binding.slots.size())
    for i in binding.slots.keys() do
      let first = (i + offset) == 0
      let expected: USize = if first then 4 else second_limit end
      h.assert_eq[USize](expected, spec.limits(i)?)
      h.assert_eq[USize](expected, binding.slots(i)?.limit())
      h.assert_eq[USize](i + offset + 1, binding.slots(i)?.position())
      if first then
        driver._load_slot(i, "a", _CounterBytes(7)) as None
      else
        driver._load_slot(i, "other", _CounterBytes(13)) as None
      end
    end
    driver._seal_restore()
    _sealed(h, driver)?
    driver

  fun _fresh(h: pt.TestHelper, spec: _CommittedCoordSpec): _Driver ? =>
    let driver: _Driver = spec.bind_fresh(18) as _Driver iso^
    _check(h, driver, spec, 18)?
    _sealed(h, driver)?
    driver

  fun _check(
    h: pt.TestHelper,
    driver: _Driver,
    spec: _CommittedCoordSpec,
    epoch: U64)
    ?
  =>
    let binding = driver._checkpoint_binding() as _CheckpointBinding box
    h.assert_eq[String](spec.description, binding.description)
    let active = binding.epoch as _CommittedCoordEpoch
    h.assert_eq[U64](epoch, active.value)

  fun _sealed(h: pt.TestHelper, driver: _Driver) ? =>
    h.assert_eq[String](
      "checkpoint / read / driver sealed",
      driver._load_slot(0, "b", _CounterBytes(1)) as String)

class \nodoc\ iso _TestPairIsolation is pt.UnitTest
  fun name(): String => "committed/coord/isolation"

  fun apply(h: pt.TestHelper) ? =>
    let app = _PairCounters()
    for role in [as _CoordRole: _CoordConnectorRole; _CoordListenerRole]
      .values()
    do
      let spec = _PairContract(app, role, 3)?
      let other = _PairContract(app, role, 3)?
      try
        if role is _CoordConnectorRole then
          spec.cut.listener(7, 40, spec)?
        else
          spec.cut.connector(7, 40, spec)?
        end
        h.fail("accepted the wrong role")
      end
      try
        if role is _CoordConnectorRole then
          other.cut.connector(7, 40, spec)?
        else
          other.cut.listener(7, 40, spec)?
        end
        h.fail("accepted another job's cut")
      end
      h.assert_eq[String](
        "checkpoint / invalid epoch", spec.bind_fresh(0) as String)
      try
        spec._bind_restore(0, 40)?
        h.fail("accepted a zero restore epoch")
      end
      let d: _Driver = spec._bind_restore(7, 40)?
      let reason = "checkpoint / write / committed output requires a receipt"
      h.assert_eq[String](
        reason, _Checkpoint._prepare_snapshot(d, 1, 1) as String)
      h.assert_true(d.idle())
      // Even a temporary pause would seal the driver.
      d._load_slot(0, "a", _CounterBytes(1)) as None
      let pause = d.pause() as _DriverPause
      h.assert_eq[String](
        reason, _Checkpoint._prepare_snapshot(d, 1, 1, pause) as String)
      h.assert_true(d.is_paused(pause))
      h.assert_true(d.unpause(pause))
    end

class \nodoc\ iso _TestPairProgress is pt.UnitTest
  fun name(): String => "committed/coord/progress"

  fun apply(h: pt.TestHelper) ? =>
    let app = _CutExample()
    for (index, count) in _CutExample.counts().pairs() do
      let left = _PairContract(app, _CoordConnectorRole, index)?
      let right = _PairContract(app, _CoordListenerRole, index)?
      h.assert_eq[Bool](index < 2, left.one_per_frame)
      h.assert_eq[Bool](index < 2, right.one_per_frame)
      let source: _Driver = left._bind_restore(9, 40)?
      let dest: _Driver = right._bind_restore(9, 40)?
      source._seal_restore()
      dest._seal_restore()
      let run = _CutRun.bound(source, dest)
      for text in _CutExample.inputs().values() do run.run(text)? as None end
      run.check(h, _CutExample.expected(), index.string())?
      h.assert_eq[U64](45, source.completed())
      h.assert_eq[U64](count, dest.completed())
      h.assert_eq[U64](if index < 2 then 45 else 44 end, dest.original_frame())
      if index == 3 then _restart(h, left, right, source.completed())? end
    end

  fun _restart(
    h: pt.TestHelper,
    left: _CommittedCoordSpec,
    right: _CommittedCoordSpec,
    position: U64)
    ?
  =>
    let source: _Driver = left._bind_restore(10, position)?
    let dest: _Driver = right._bind_restore(10, position)?
    dest._load_slot(0, "other", _CounterBytes(3)) as None
    dest._load_slot(0, "single", _CounterBytes(1)) as None
    source._seal_restore()
    dest._seal_restore()
    h.assert_eq[U64](0, dest.completed())
    h.assert_eq[U64](45, dest.original_frame())
    let run = _CutRun.bound(source, dest)
    run.run("/x")? as None
    run.check(h, [(46, "\x00x=4")], "after filter")?
    h.assert_eq[U64](1, dest.completed())
    h.assert_array_eq[U8](_wire(10, 46)?, run.transfers(0)?)
    for stale in [_wire(9, 46)?; _wire(10, 45)?].values() do
      let probe: _Driver = right._bind_restore(10, position)?
      probe._seal_restore()
      h.assert_eq[String](
        "peer / invalid transfer / stage 2 result",
        probe.start(stale) as String)
      h.assert_true(probe.stopped())
      h.assert_eq[U64](0, probe.completed())
    end

  fun _wire(epoch: U64, frame: U64): _Bytes ? =>
    let send = _Transfer.for_epoch(epoch)?
    _CutExample.unpack(send(["x"], frame) as Array[ByteSeq] val)?
