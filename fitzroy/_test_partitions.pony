use pt = "pony_test"

class \nodoc\ iso _TestPartitions is pt.UnitTest
  fun name(): String => "status/partitions"

  fun apply(h: pt.TestHelper) ? =>
    let all_ids: _Bytes = [0; 0; 0; 2; 0; 7]
    let all_counts: _Bytes = [0; 0; 0; 2; 0; 12]
    h.assert_true(_StatusWire.request(all_ids) is _AllQuery)
    h.assert_true(_StatusWire.request(all_counts) is _AllCountQuery)
    let ids: _Bytes = [0; 0; 0; 2; 0; 19]
    let counts: _Bytes = [0; 0; 0; 2; 0; 23]
    let bad: _Bytes = [0; 0; 0; 3; 0; 19]
    h.assert_true(_StatusWire.request(ids) is _StatelessQuery)
    h.assert_true(_StatusWire.request(counts) is _StatelessCountQuery)
    h.assert_true(_StatusWire.request(bad) is None)

    let windows = Fitzroy.count_windows(2).over(_WindowCount)
    let first = _Split[String, String](_Words(), _Parts, 3)
    let window =
      _WindowPath[String, String, _Counter](first, _Word, windows, 2)
    let last = _Split[String, String](_Tally(window, 2), _Parts, 3)
    let local = _Partitions.local(last)
    _check(
      h,
      local,
      "{\"1\":{\"initializer\":[\"1\"]},\"4\":{\"initializer\":[\"4\"]}}",
      "{\"1\":{\"initializer\":1},\"4\":{\"initializer\":1}}",
      "{\"2\":{\"initializer\":[\"2\"]},\"3\":{\"initializer\":[\"3\"]}}",
      "{\"2\":{\"initializer\":1},\"3\":{\"initializer\":1}}")?
    let custom = _Split[String, None](_Words(), _Nulls, 2)
    _check(
      h,
      _Partitions.local(custom),
      "{\"1\":{\"initializer\":[\"1\"]}}",
      "{\"1\":{\"initializer\":1}}")?

    let src = Pipeline[String]._from("Input", _Words())
    let sink = TCPSinkConfig[String](_Text, "::1", 1)
    let keyed = src.local_key_by(_Word).to[String, _Counter](_Count, 1)
    let state = keyed.to_sink(sink)._prepare() as _Routes
    _check(
      h,
      _Partitions.pair(state.edges, true, state.preferred()),
      "{}",
      "{}",
      "{\"1\":{\"worker1\":[\"1\"]}}",
      "{\"1\":{\"worker1\":1}}")?
    _check(
      h,
      _Partitions.pair(state.edges, false, state.preferred()),
      "{}",
      "{}")?
    let split = keyed.to[String](_Named("Repeat"), 5)
    let mix = split.collect().to[String, _Counter](_Count, 1)
      .to[String](_Named("Repeat"), 5).to_sink(sink)._prepare() as _Routes
    h.assert_true(mix.edges(mix.preferred())?.kind is _Selected)
    _check(
      h,
      _Partitions.pair(mix.edges, true, mix.preferred()),
      "{\"2\":{\"worker1\":[\"2\"]}}",
      "{\"2\":{\"worker1\":1}}",
      "{\"1\":{\"worker1\":[\"1\"]}}",
      "{\"1\":{\"worker1\":1}}")?
    _check(
      h,
      _Partitions.pair(mix.edges, false, mix.preferred()),
      "{\"4\":{\"initializer\":[\"4\"]}}",
      "{\"4\":{\"initializer\":1}}",
      "{\"3\":{\"initializer\":[\"3\"]}}",
      "{\"3\":{\"initializer\":1}}")?

    let group = Fitzroy.to_sinks[String](split, sink, [sink])
    let routes = group._prepare() as _Routes
    let cut = routes.preferred()
    h.assert_true(routes.edges(cut)?.computed())
    h.assert_eq[USize](2, routes.edges(cut)?.position)
    routes.sender(cut)?
    routes.receiver(cut)?
    _check(
      h,
      _Partitions.pair(routes.edges, true, routes.preferred()),
      "{\"2\":{\"worker1\":[\"2\"]}}",
      "{\"2\":{\"worker1\":1}}",
      "{\"1\":{\"worker1\":[\"1\"]}}",
      "{\"1\":{\"worker1\":1}}")?
    _check(
      h,
      _Partitions.pair(routes.edges, false, routes.preferred()),
      "{}",
      "{}")?

  fun _check(
    h: pt.TestHelper,
    parts: _Partitions,
    ids: String,
    counts: String,
    keyed_ids: String = "{}",
    keyed_counts: String = "{}")
    ?
  =>
    _reply(h, parts, _StatelessQuery, 20, ids)?
    _reply(h, parts, _StatelessCountQuery, 24, counts)?
    _reply(h, parts, _AllQuery, 8, _both(keyed_ids, ids))?
    _reply(h, parts, _AllCountQuery, 13, _both(keyed_counts, counts))?

  fun _both(state: String, stateless: String): String =>
    "{\"state_partitions\":" + state +
      ",\"stateless_partitions\":" + stateless + "}"

  fun _reply(
    h: pt.TestHelper,
    parts: _Partitions,
    query: _PartitionQuery,
    id: U8,
    body: String)
    ?
  =>
    let packet = _Join(_StatusWire.partitions(parts, query)?)
    h.assert_eq[String](
      String.from_array([0; 0; 0; body.size().u8() + 2; 0; id]) + body,
      String.from_array(packet))
