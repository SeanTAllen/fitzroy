use buffered = "buffered"
use pt = "pony_test"

primitive \nodoc\ _SameKey
  fun apply(input: String): String => "collect-key-0"

class \nodoc\ iso _TestCollect is pt.UnitTest
  fun name(): String => "collect/workers"

  fun apply(h: pt.TestHelper) ? =>
    let src = _MergeFixture.source()
    let sink = _MergeFixture.sink()
    let app = src.collect().to[String, _Counter](_Count, 1).to_sink(sink)
    let fixed = src.key_by(_SameKey).to[String, _Counter](_Count, 1)
      .to_sink(sink)
    let local = src.local_collect().to[String, _Counter](_Count, 1)
    let local_app = local.to_sink(sink)
    let job = app._job("A", "1") as _Job
    let again = _MergeFixture.source().collect().to[String, _Counter](_Count, 1)
      .to_sink(sink)._job("A", "1") as _Job
    h.assert_eq[String](job.description, again.description)
    let local_job = local_app._job("A", "1") as _Job
    let ordinary = fixed._job("A", "1") as _Job
    let other = src.local_key_by(_SameKey).to[String, _Counter](_Count, 1)
      .to_sink(sink)._job("A", "1") as _Job
    _different(h, job, ordinary)?
    _different(h, job, local_job)?
    _different(h, local_job, other)?
    let prefix = src.key_by(_SameKey).to[String, _Counter](_Count, 1)
    let shared = prefix.collect().to[String, _Counter](_Count, 1)
      .to_sink(sink)._job("A", "1") as _Job
    let later = prefix.local_collect().to[String, _Counter](_Count, 1)
      .to_sink(sink)._job("A", "1") as _Job
    h.assert_eq[USize](shared.routes.preferred(), later.routes.preferred())
    _different(h, shared, later)?
    let routes = job.routes
    let cut = routes.preferred()
    h.assert_true(routes.edges(cut)?.kind is _Selected)
    let first = _Join(routes.sender(cut)?.start("a".array()) as _SinkBuffers)
      .trim(4)
    h.assert_true(_Record(first, 1, 0, false)?.key is None)
    let with_key = ordinary.routes.sender(cut)?.start("a".array())
      as _SinkBuffers
    let keyed = _Join(with_key).trim(4)
    h.assert_eq[String](
      "collect-key-0", _Record(keyed, 1, 0, true)?.key as String)
    h.assert_true(first.size() < keyed.size())
    let reject = routes.receiver(cut)?
    h.assert_eq[String](
      "peer / invalid transfer / stage 1 key", reject(keyed, 1) as String)
    _pair(h, routes)?
    _pair(h, local_job.routes)?
    let totals = local.collect().to[String, _Counter](_Count, 1)
    let pair = totals.to_sink(sink)._prepare() as _Routes
    h.assert_eq[USize](2, pair.edges(pair.preferred())?.position)
    _pair(h, pair)?

  fun _different(h: pt.TestHelper, a: _Job, b: _Job) ? =>
    let hello = _Join(_Signals.encode(_Hello, a)?).trim(4)
    h.assert_true(_Signals.decode(hello, b)? is _Mismatch)

  fun _pair(h: pt.TestHelper, routes: _Routes) ? =>
    let sender = routes.sender(routes.preferred())?
    let receiver = _Driver(routes.receiver(routes.preferred())?)
    h.assert_eq[String]("1", _RunFrame(sender, "a".array(), receiver)?)
    h.assert_eq[String]("2", _RunFrame(sender, "b".array(), receiver)?)

class \nodoc\ iso _TestCollectMerge is pt.UnitTest
  fun name(): String => "collect/merge"

  fun apply(h: pt.TestHelper) ? =>
    let src = _MergeFixture.source()
    let global = src.collect()
    let local = src.local_collect()
    let ordinary = src.key_by(_SameKey)
    for both in [global; local].values() do
      let launch = _merge(both, both)
      launch.endpoints() as _MergedEndpoints
      (let left, let right) = launch.bind()
      _Value(h, left("a".array(), 1), "1")
      _Value(h, right("b".array(), 2), "2")
      _Value(h, left("c".array(), 3), "3")
    end
    let reason = "merge requires matching collect selectors"
    h.assert_eq[String](reason, _merge(global, ordinary).endpoints() as String)
    h.assert_eq[String](reason, _merge(ordinary, local).endpoints() as String)
    h.assert_eq[String](reason, _merge(local, global).endpoints() as String)

  fun _merge(left: KeyedPipeline[String], right: KeyedPipeline[String])
    : _MergedLaunch
  =>
    left.merge[String](right).to[String, _Counter](_Count, 1)
      .to_sink(_MergeFixture.sink())._binding()

class \nodoc\ iso _TestCollectReplay is pt.UnitTest
  fun name(): String => "collect/replay"

  fun apply(h: pt.TestHelper) ? =>
    let input = ReplaySourceConfig[String](_Stamp, "::1", 0, "clock")
    let src = Fitzroy.replay_source[String]("Input", input)
    let sink = _MergeFixture.sink()
    let global = src.collect()
    let local = src.local_collect()
    let fixed = src.key_by(_SameKey)
    let app = global.to[String, _Counter](_Count, 1, _CounterCodec)
      .to_sink(sink)
    let ordinary = fixed.to[String, _Counter](_Count, 1, _CounterCodec)
      .to_sink(sink)
    let spec = app._checkpoint_spec("A", "1") as _CheckpointSpec
    let other = ordinary._checkpoint_spec("A", "1") as _CheckpointSpec
    let driver: _Driver = spec.bind()
    h.assert_eq[String]("1", _RunFrame(driver, "1".array())?)
    let fresh = _restart(h, spec, other, driver)?
    h.assert_eq[String]("2", _RunFrame(fresh, "2".array())?)
    let coord = app._coordinated_spec("A", "1", _CoordListenerRole)
      as _CoordinatedSpec
    let alt = ordinary._coordinated_spec("A", "1", _CoordListenerRole)
      as _CoordinatedSpec
    h.assert_ne[String](coord.description, alt.description)
    let id = _ReceiverFixture.id()
    h.assert_ne[String](
      _CommittedSpec(spec, id, "text")?.description,
      _CommittedSpec(other, id, "text")?.description)
    let reason = "stage 1 / Count / local_collect requires a plain TCP source"
    let unsupported = local.to[String, _Counter](_Count, 1, _CounterCodec)
      .to_sink(sink)
    h.assert_eq[String](
      reason, unsupported._checkpoint_spec("A", "1") as String)

    let windows = Fitzroy.range_windows(6).with_slide(2).aligned()
      .over(_WindowCount)
    let open = global.to_window(windows, 1, _CounterCodec).to_sink(sink)
    let per_key = fixed.to_window(windows, 1, _CounterCodec).to_sink(sink)
    let invalid = local.to_window(windows, 1, _CounterCodec).to_sink(sink)
    h.assert_eq[String](reason, invalid._checkpoint_spec("A", "1") as String)
    let a = open._checkpoint_spec("A", "1") as _CheckpointSpec
    let b = per_key._checkpoint_spec("A", "1") as _CheckpointSpec
    let live: _Driver = a.bind()
    _CollectOutputs(h, live, "1")?
    let resumed = _restart(h, a, b, live)?
    _CollectOutputs(h, resumed, "2")?
    h.assert_eq[String](
      "collect-key-0/6/2,", _PaneFixture.flush(h, resumed)?)

    // Supply a valid state under the wrong key.
    let rejected = "checkpoint / read / stage 1 / Count / state decode failed"
    let saved: _Driver = spec._bind_at(1)
    let w = buffered.Writer
    w.u64_be(1)
    h.assert_eq[String](
      rejected, saved._load_slot(0, "user", _Join(w.done())) as String)
    let bad: _Driver = a._bind_at(1)
    w.u8(0)
    w.u64_be(1)
    w.u64_be(1)
    h.assert_true(bad._load_slot(0, "", _Join(w.done())) is None)
    w.u64_be(1)
    w.u64_be(1)
    w.u64_be(1)
    h.assert_eq[String](
      rejected, bad._load_slot(0, "user", _Join(w.done())) as String)

  fun _restart(
    h: pt.TestHelper,
    spec: _CheckpointSpec,
    other: _CheckpointSpec,
    driver: _Driver)
    : _Driver ?
  =>
    let output = _CaptureImage
    let snap = _Checkpoint.snapshot(driver, output) as _Snapshot
    _FinishSnap(h, snap)?
    let data = output.data()
    h.assert_eq[String](
      "checkpoint / read / incompatible checkpoint description",
      _Checkpoint.restore(other, _ReadImage(data)) as String)
    let rest = _Checkpoint.restore(spec, _ReadImage(data)) as _Restore
    (let restored, _) = _FinishRestore(h, rest)?
    consume restored

class \nodoc\ iso _TestCollectCommitted is pt.UnitTest
  fun name(): String => "collect/committed"

  fun apply(h: pt.TestHelper) ? =>
    let input = ReplaySourceConfig[String](_Stamp, "::1", 0, "clock")
    let counts = Fitzroy.replay_source[String]("Input", input)
      .collect().to[String, _Counter](_Count, 1, _CounterCodec)
    let app =
      Fitzroy.to_committed_sink[String](
        counts, _StringCodec, _TestDeclaration.id())
    let routes = app._routes(_Registrations) as _CommittedRoutes
    let cut = routes.preferred()
    h.assert_true(routes.edges(cut)?.kind is _Selected)
    let pair = _CutRun.pair(routes, cut, 40, 9)?
    pair.run("7")? as None
    pair.run("8")? as None
    pair.check(h, [(41, "1"); (42, "2")], "collect")?
    let first = pair.transfers(0)?
    h.assert_true(_Record(first, 1, 40, false, 40, 9)?.key is None)
    let wrong = routes.cut(cut)?.listener(10, 40, Array[_StateSlot])?
    h.assert_eq[String](
      "peer / invalid transfer / stage 1 key", wrong.start(first) as String)
