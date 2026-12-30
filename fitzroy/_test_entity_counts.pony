use pt = "pony_test"

class \nodoc\ iso _TestEntityCounts is pt.UnitTest
  fun name(): String => "status/entity-counts"

  fun apply(h: pt.TestHelper) ? =>
    let query: _Bytes = [0; 0; 0; 2; 0; 21]
    h.assert_true(_StatusWire.request(query) is _EntityCountQuery)
    _check(h, [], [], "{}")?
    _check(h, [2; 7], None, "{\"2\":0,\"7\":0}")?
    _check(h, [2; 7], [12; 3], "{\"2\":12,\"7\":3}")?
    for counts in [as Array[USize] val: []; [1; 2]].values() do
      try
        _StatusWire.entities([1], counts)?
        h.fail("accepted mismatched counts")
      end
    end
    for stages in [as Array[USize] val: []; [1]].values() do
      try
        _StatusWire.entities(stages, _CountsUnavailable)?
        h.fail("reported counts for an unavailable session")
      end
    end
    let positions = recover trn Array[USize] end
    var i: USize = 1
    while i <= 40 do
      positions.push(i)
      i = i + 1
    end
    let packet = _Join(_StatusWire.entities(consume positions, None)?)
    h.assert_eq[USize](278, packet.size())
    h.assert_array_eq[U8]([0; 0; 1; 18; 0; 22], packet.trim(0, 6))

    let local = _Tally(_Tally(_Words(), 4), 4)
    let driver = _Driver(local.bind(_Write[String](_Text)))
    let before = driver.key_counts()
    for word in ["a"; "b"; "c"; "b"].values() do
      driver.start(word.array()) as _SinkBuffers
      h.assert_true(driver.written())
    end
    h.assert_array_eq[USize]([0; 0], before)
    h.assert_array_eq[USize]([3; 2], driver.key_counts())
    _pair(h)?
    _windows(h)?

  fun _check(
    h: pt.TestHelper,
    positions: Array[USize] val,
    counts: (Array[USize] val | None),
    body: String)
    ?
  =>
    let packet = _Join(_StatusWire.entities(positions, counts)?)
    h.assert_eq[String](
      String.from_array([0; 0; 0; body.size().u8() + 2; 0; 22]) + body,
      String.from_array(packet))

  fun _pair(h: pt.TestHelper) ? =>
    let src = Pipeline[String]._from("Input", _Words())
    let sink = TCPSinkConfig[String](_Text, "::1", 1)
    let keyed = src.local_key_by(_Word).to[String, _Counter](_Count, 3)
    for tail in [keyed.collect(); keyed.key_by(_Word)].values() do
      let app = tail.to[String, _Counter](_Count, 3).to_sink(sink)
      let routes = app._prepare() as _Routes
      let cut = routes.preferred()
      h.assert_true(routes.edges(cut)?.kind is _Selected)
      let sender = routes.sender(cut)?
      let receiver = _Driver(routes.receiver(cut)?)
      for word in ["a"; "b"; "c"].values() do
        let packets = _CoordApp.drive_transfers(sender, word)?
        h.assert_eq[USize](1, packets.size())
        receiver.start(packets(0)?) as _SinkBuffers
        h.assert_true(receiver.written())
      end
      h.assert_array_eq[USize]([3], sender.key_counts())
      h.assert_array_eq[USize]([1], receiver.key_counts())
    end

  fun _windows(h: pt.TestHelper) ? =>
    let range = Fitzroy.range_windows(10).aligned()
    let specs: Array[Windows[String, String, _Counter]] val =
      [ range.over(_WindowCount)
        range.with_slide(5).over(_WindowCount)
        Fitzroy.count_windows(2).over(_WindowCount)
        Fitzroy.ephemeral_windows(10, 5).over(_WindowCount) ]
    for spec in specs.values() do
      let clock: _FrameTime = _FrameTime
      let step = spec._step(_Word, 2, "", clock, _Write[String](_Text))
      clock.stamp(1)
      step("a", 1)
      step("b", 2)
      _held(h, step, 2)
      match step
      | let sliding: _SlidingStep[String, String, _Counter] =>
        clock.stamp(6)
        sliding("a", 3)
        _held(h, step, 2)
      | let sessions: _EphemeralStep[String, String, _Counter] =>
        clock.stamp(12)
        _Value(h, sessions("a", 3), "a/12/2")
        _held(h, step, 2)
        clock.stamp(16)
        _Value(h, sessions("b", 4), "b/16/2")
        _held(h, step, 1)
      end
    end
    let window =
      _WindowPath[String, String, _Counter](
        _Words(), _Word, Fitzroy.count_windows(1).over(_WindowCount), 2)
    let driver = _Driver(_Tally(window, 2).bind(_Write[String](_Text)))
    driver.start("a".array()) as _SinkBuffers
    h.assert_array_eq[USize]([1; 1], driver.key_counts())

  fun _held(h: pt.TestHelper, step: _Step[String], count: USize) =>
    let live: Array[USize] val = step.key_counts(recover iso Array[USize] end)
    h.assert_array_eq[USize]([count], live)
