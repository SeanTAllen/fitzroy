use pt = "pony_test"

class \nodoc\ iso _TestStatusPhase is pt.UnitTest
  fun name(): String => "status/phase"

  fun apply(h: pt.TestHelper) =>
    let life = _Lifecycle(_Connecting)
    h.assert_true(life.status() is _Uninitialized)
    h.assert_false(life.source_bound())
    h.assert_true(life.connected())
    h.assert_false(life.source_bound())
    h.assert_true(life.bound())
    h.assert_true(life.source_bound())
    h.assert_true(life.status() is _Uninitialized)
    h.assert_true(life.accept())
    h.assert_true(life.source_bound())
    h.assert_true(life.status() is _Uninitialized)
    h.assert_true(life.started())
    h.assert_true(life.source_bound())
    h.assert_true(life.status() is _Running)
    h.assert_true(life.drain())
    h.assert_true(life.source_bound())
    h.assert_true(life.status() is _Draining)
    h.assert_true(life.drained())
    h.assert_false(life.source_bound())
    h.assert_true(life.status() is _Finished)
    let listener = _Lifecycle(_Binding)
    h.assert_true(listener.bound())
    h.assert_true(listener.accept())
    h.assert_true(listener.started())
    h.assert_true(listener.status() is _Running)
    h.assert_true(listener.drain())
    h.assert_true(listener.status() is _Draining)
    h.assert_true(listener.drained())
    h.assert_true(listener.status() is _Finished)
    let failed = _Lifecycle(_Binding)
    h.assert_true(failed.bound())
    h.assert_true(failed.fail())
    h.assert_false(failed.source_bound())
    h.assert_true(failed.status() is _Finished)

class \nodoc\ iso _TestStatusPort is pt.UnitTest
  fun name(): String => "status/port"

  fun apply(h: pt.TestHelper) =>
    let endpoints =
      _Endpoints("test", "127.0.0.1", 1, None, "0.0.0.0", 2, [("::1", 3)])
    let ports: Array[U16] val = [0; 1; 2; 3; 4]
    for port in ports.values() do
      h.assert_false(_StatusPort.available(port, endpoints, 4))
    end
    h.assert_true(_StatusPort.available(5, endpoints, 4))

    let right = _Endpoints("right", "127.0.0.1", 5, None, "0.0.0.0", 2)
    for port in ports.values() do
      h.assert_false(_StatusPort.merged(port, endpoints, right, 4))
    end
    h.assert_false(_StatusPort.merged(5, endpoints, right, 4))
    h.assert_true(_StatusPort.merged(6, endpoints, right, 4))

class \nodoc\ iso _TestStatusWire is pt.UnitTest
  fun name(): String => "status/wire"

  fun apply(h: pt.TestHelper) ? =>
    let request: Array[U8] val = [0; 0; 0; 2; 0; 9]
    h.assert_true(_StatusWire.request(request) is _ClusterQuery)
    let ids: Array[U8] val = [0; 0; 0; 2; 0; 14]
    h.assert_true(_StatusWire.request(ids) is _SourceIdsQuery)
    h.assert_eq[String](
      "9810936489719259042164684688442836329",
      _StatusWire.source_id("Input", false)?)
    h.assert_eq[String](
      "36495755345162841133819368395580604978",
      _StatusWire.source_id("Input", true)?)
    h.assert_eq[String](
      "76305392602492389714535964940095789819",
      _StatusWire.source_id("Other", false)?)
    let only = _StatusWire.merged_sources("A", "A", false, true)?
    h.assert_eq[String](
      "{\"source_ids\":[\"334976978643887780055657067696908131615\"]}",
      String.from_array(_Join(only).trim(6)))
    for bound in [true; false].values() do
      let expected = _StatusWire.sources(if bound then ("Input", false) end)?
      let left = _StatusWire.merged_sources("Input", "Other", bound, false)?
      let right = _StatusWire.merged_sources("Other", "Input", false, bound)?
      h.assert_array_eq[U8](_Join(expected), _Join(left))
      h.assert_array_eq[U8](_Join(expected), _Join(right))
    end
    h.assert_true(_StatusWire.request(request.trim(0, 5)) is None)
    for i in request.keys() do
      let wrong = request.clone()
      wrong.update(i, 1)?
      h.assert_true(_StatusWire.request(consume wrong) is None)
    end
    h.assert_eq[String](
      "\x00\x00\x00\x02\x00\x0b", _bytes(_Uninitialized, true))
    let body: String val =
      "{\"processing_messages\":false,\"worker_names\":[\"initializer\"," +
      "\"worker1\"],\"worker_count\":2}"
    let encoded = _bytes(_Draining, true)
    h.assert_eq[String](body, encoded.trim(6))
    h.assert_eq[U8](body.size().u8() + 2, encoded(3)?)
    h.assert_eq[String]("\x00\x0a", encoded.trim(4, 6))

  fun _bytes(phase: (_Uninitialized | _Running | _Draining), pair: Bool)
    : String
  =>
    let out = recover iso Array[U8] end
    for part in _StatusWire.reply(phase, pair).values() do out.append(part) end
    String.from_array(consume out)
