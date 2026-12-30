use pt = "pony_test"

class \nodoc\ iso _TestPairQueries is pt.UnitTest
  fun name(): String => "pair/command/queries"

  fun apply(h: pt.TestHelper) ? =>
    _startup(h, _BeforePair)
    for (i, n) in _PairCounters.counts().pairs() do
      let sample = _PairFixture.counters(i)?
      let left = _parts(h, sample.left)?
      let right = _parts(h, sample.right)?
      let stages: Array[USize] val = [1; 2]
      let keys: Array[USize] val = [2; 1]
      h.assert_array_eq[USize](stages.slice(0, n), left.state)
      h.assert_array_eq[USize](stages.slice(n), right.state)
      h.assert_array_eq[USize](keys.slice(0, n), sample.source.key_counts())
      h.assert_array_eq[USize](keys.slice(n), sample.dest.key_counts())
    end
    let f = _TestOrigin(h, 3 where app = _PairCounters())?
    try
      _startup(h, f.owner)
      _startup(h, f.d.owner)
      f.connect()?
      _ready(f, 0, 0)?
      for key in ["a"; "a"; "b"].values() do f.input(key)? end
      _active(f, _Running)?
      f.prepare()?
      _active(f, _Running)?
      f.publish()?
      _active(f, _Running)?
      f.receive()?
      f.owner.settled(h, f.s.current()?)
      h.assert_true(f.owner.status() is _Draining)
      h.assert_true(f.d.owner.status() is _Running)
      _sources(f)?
      f.send()?
      f.d.sequence = f.sequence
      _active(f, _Draining)?
      f.d.complete_output()?
      _active(f, _Draining)?
      f.d.owner.settled(h, _OutputFinished)
      _active(f, _Draining)?
      f.s.close_now = false
      f.d.s.close_now = false
      f.receive()?
      f.send()?
      h.assert_eq[USize](1, f.s.closes)
      h.assert_eq[USize](1, f.d.s.closes)
      _active(f, _Draining)?
      f.owner.closed()
      f.d.owner.closed()
      h.assert_eq[U64](3, f.result()? as U64)
      h.assert_eq[U64](3, f.d.result()? as U64)
      _closed(h, f.owner)
      _closed(h, f.d.owner)
    else error
    then f.dispose()
    end
    let g = _TestOrigin(h where prior = f.roots)?
    try
      g.connect(3, true)?
      _ready(g, 2, 1)?
      g.owner.fail("cancel")
      g.d.owner.fail("cancel")
      _closed(h, g.owner)
      _closed(h, g.d.owner)
    else error
    then g.dispose()
    end

  fun _parts(h: pt.TestHelper, prior: _CommittedCoordSpec): _Partitions ? =>
    (let spec, let status) =
      _PairContract.setup(_PairCounters(4), prior.role, prior.cut_index, 7)?
    h.assert_eq[String](prior.description, spec.description)
    h.assert_eq[String](prior.wire_description, spec.wire_description)
    (let port, let parts) = status as (U16, _Partitions)
    h.assert_eq[U16](7, port)
    h.assert_eq[Bool](prior.role is _CoordConnectorRole, parts.connector)
    parts

  fun _startup(h: pt.TestHelper, worker: _PairView) =>
    h.assert_true(worker.status() is _Uninitialized)
    h.assert_true(worker.source_id() is None)
    h.assert_true(worker.key_counts() is _CountsUnavailable)

  fun _ready(f: _TestOrigin, a: USize, b: USize) ? =>
    let h = f.h
    h.assert_false(f.owner.input_listening(f.s))
    h.assert_false(f.owner.input_ready(f.s))
    h.assert_true(f.owner.source_id() is None)
    h.assert_true(f.owner.input_listening(h))
    h.assert_true(f.owner.status() is _Uninitialized)
    h.assert_true(f.d.owner.status() is _Running)
    _sources(f)?
    h.assert_array_eq[USize]([a], f.owner.key_counts() as Array[USize] val)
    h.assert_array_eq[USize]([b], f.d.owner.key_counts() as Array[USize] val)
    h.assert_true(f.owner.input_ready(h))
    h.assert_true(f.owner.status() is _Running)

  fun _sources(f: _TestOrigin) ? =>
    (let source_name, let pair) = f.owner.source_id() as (String, Bool)
    f.h.assert_eq[String]("Input", source_name)
    f.h.assert_true(pair)
    f.h.assert_true(f.d.owner.source_id() is None)

  fun _active(f: _TestOrigin, phase: _StatusPhase) ? =>
    let h = f.h
    _sources(f)?
    h.assert_true(f.owner.status() is phase)
    h.assert_true(f.d.owner.status() is phase)
    h.assert_array_eq[USize]([2], f.owner.key_counts() as Array[USize] val)
    h.assert_array_eq[USize]([1], f.d.owner.key_counts() as Array[USize] val)

  fun _closed(h: pt.TestHelper, worker: _PairView) =>
    h.assert_true(worker.status() is _Finished)
    h.assert_true(worker.source_id() is None)
    h.assert_true(worker.key_counts() is _CountsUnavailable)
