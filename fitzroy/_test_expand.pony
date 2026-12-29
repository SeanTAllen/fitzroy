use pt = "pony_test"
use time = "time"

class \nodoc\ iso _TestExpansion is pt.UnitTest
  fun name(): String => "expansion/nested"

  fun apply(h: pt.TestHelper) ? =>
    let path = _Nested(7)
    let flow: _Driver = _Driver(path.bind(_Write[String](_Text)))
    let other: _Driver = _Driver(path.bind(_Write[String](_Text)))
    let frame = "abc,defg"
    let expected: Array[String] val = ["a"; "b"; "c"; "d"; "e"; "f"; "g"]
    _Drain(h, flow, frame, expected)?
    _Drain(h, flow, "", [])?
    _Drain(h, other, frame, expected)?
    _Drain(h, flow, frame, expected)?
    h.assert_eq[U64](3, flow.records())
    h.assert_eq[U64](1, other.records())
    h.assert_true(flow.close() is None)

    let limit: _Driver = _Driver(_Nested(6).bind(_Write[String](_Text)))
    _Drain(
      h,
      limit,
      frame,
      ["a"; "b"; "c"; "d"; "e"; "f"],
      "stage 2 / Letters / output limit 6")?
    let invalid = _Nested(0)
    h.assert_eq[String](
      "stage 2 / Letters / max_outputs must be positive",
      invalid.issue() as String)

    let first = _Split[String, String](_Words(), _Parts, 0)
    let later = _Split[String, String](first, _Letters, 2)
    h.assert_eq[String](
      "stage 1 / Parts / max_outputs must be positive", later.issue() as String)

    // Update once before expansion and once per copy of the count.
    let counts = _Tally(_Words(), 1)
    let twice = _Split[String, String](counts, _Repeat, 2)
    let keyed: _Driver =
      _Driver(_Tally(twice, 2).bind(_Write[String](_Text)))
    _Drain(h, keyed, "a", ["1"; "2"])?
    _Drain(h, keyed, "a", ["1"; "2"])?

    let nulls = _Split[String, None](_Words(), _Nulls, 2)
    let arrays = _Split[None, Array[U8] val](nulls, _Arrays, 4)
    let values: _Driver = _Driver(arrays.bind(_Write[Array[U8] val](_Length)))
    _Drain(h, values, "a", ["0"; "2"; "0"; "2"])?

    let words = _Split[String, String](_Words(), _Repeat, 1)
    let none = _Split[String, String](words, _Skip, 1)
    let empty: _Driver = _Driver(none.bind(_Write[String](_Text)))
    _Drain(h, empty, "a", [], "stage 1 / Twice / output limit 1")?

primitive \nodoc\ _Nested
  fun apply(limit: USize): _Path[String] =>
    let parts = _Split[String, String](_Words(), _Parts, 2)
    _Split[String, String](parts, _Letters, limit)

primitive \nodoc\ _Parts
  fun name(): String => "Parts"

  fun apply(input: String): Iterator[String] =>
    let items: Array[String] val = input.split(",")
    items.values()

primitive \nodoc\ _Letters
  fun name(): String => "Letters"

  fun apply(input: String): Iterator[String] =>
    let items = Array[String]
    var i: USize = 0
    while i < input.size() do
      items.push(input.trim(i, i + 1))
      i = i + 1
    end
    items.values()

primitive \nodoc\ _Repeat
  fun name(): String => "Twice"

  fun apply(input: String): Iterator[String] =>
    let items: Array[String] val = [input; input]
    items.values()

primitive \nodoc\ _Skip
  fun name(): String => "Skip"
  fun apply(input: String): Iterator[String] => Array[String].values()

primitive \nodoc\ _Drain
  fun apply(
    h: pt.TestHelper,
    driver: _Driver,
    input: String,
    expected: Array[String] val,
    failure: (String | None) = None)
    ?
  =>
    var action = driver.start(input.array())
    var count: USize = 0
    var turns: USize = 0
    var reason: (String | None) = None
    while true do
      turns = turns + 1
      if turns > 50 then
        h.fail("no progress through the frame")
        return
      end
      match \exhaustive\ action
      | let _: _Batch => error
      | let output: Array[ByteSeq] val =>
        _Value(h, output, expected(count)?)
        count = count + 1
        h.assert_true(driver.written())
      | let message: String =>
        reason = message
        break
      | None => None
      end
      if not driver.pending() then break end
      action = driver.resume()
    end
    h.assert_eq[USize](expected.size(), count)
    match failure
    | let message: String =>
      h.assert_eq[String](message, reason as String)
      h.assert_true(driver.blocked())
    else h.assert_true(reason is None)
    end

class \nodoc\ iso _TestCredit is pt.UnitTest
  fun name(): String => "expansion/credit"

  fun apply(h: pt.TestHelper) ? =>
    h.long_test(time.Nanos.from_seconds(5))
    let trace = _Trace(h)
    let path = _Split[String, String](_Words(), _Observed(trace), 2)
    let flow: _Driver = _Driver(path.bind(_Write[String](_Text)))
    h.assert_true(flow.start("ab".array()) is None)
    let bytes = flow.resume() as Array[ByteSeq] val
    _Value(h, bytes, "a")
    let send: _Send = _Send
    let socket = _ScriptedSender(send, bytes)
    h.assert_true(send.offer(bytes, socket))
    if not h.assert_true((flow.resume() is None) and flow.pending()) then
      h.complete(false)
      return
    end
    h.assert_true(send.flush(socket))
    h.assert_false(send.sent(9, socket))
    if not h.assert_true((flow.resume() is None) and flow.pending()) then
      h.complete(false)
      return
    end
    trace.mark("before completion")
    h.assert_true(send.sent(1, socket))
    h.assert_true(flow.written())
    _Value(h, flow.resume() as Array[ByteSeq] val, "b")
    h.assert_true(flow.written())
    h.assert_true(flow.resume() is None)
    h.assert_false(flow.pending())
    h.assert_true(flow.close() is None)

    let stopped: _Driver = _Driver(path.bind(_Write[String](_Text)))
    h.assert_true(stopped.start("xy".array()) is None)
    h.assert_eq[String](
      "input / incomplete computation", stopped.close() as String)
    h.assert_true(stopped.resume() is None)
    h.assert_false(stopped.written())

    let busy: _Driver = _Driver(path.bind(_Write[String](_Text)))
    h.assert_true(busy.start("pq".array()) is None)
    _Value(h, busy.resume() as Array[ByteSeq] val, "p")
    h.assert_eq[String]("output / incomplete write", busy.close() as String)
    h.assert_false(busy.written())
    h.assert_true(busy.resume() is None)

    let full = _Split[String, String](_Words(), _Observed(trace), 1)
    let limited: _Driver = _Driver(full.bind(_Write[String](_Text)))
    _Drain(h, limited, "cd", ["c"], "stage 1 / Observe / output limit 1")?
    trace.check()

class \nodoc\ val _Observed
  let _trace: _Trace

  new val create(trace: _Trace) => _trace = trace
  fun name(): String => "Observe"

  fun apply(input: String): Iterator[String] ? =>
    _trace.mark("apply " + input)
    if input == "error" then error end
    _Values(input, _trace)

class \nodoc\ _Values is Iterator[String]
  let _input: String
  let _trace: _Trace
  var _i: USize = 0

  new create(input: String, trace: _Trace) =>
    _input = input
    _trace = trace

  fun has_next(): Bool =>
    _trace.mark("probe")
    _i < _input.size()

  fun ref next(): String ? =>
    if _i >= _input.size() then error end
    let item = _input.trim(_i, _i + 1)
    _i = _i + 1
    _trace.mark(item)
    if item == "!" then error end
    item

actor \nodoc\ _Trace
  let _h: pt.TestHelper
  embed _items: Array[String] = Array[String]

  new create(h: pt.TestHelper) => _h = h

  be mark(item: String) => _items.push(item)

  be check() =>
    let expected: Array[String] val =
      [ "apply ab"; "probe"; "a"; "before completion"; "probe"; "b"; "probe"
        "apply xy"
        "apply pq"; "probe"; "p"
        "apply cd"; "probe"; "c"; "probe" ]
    _h.assert_array_eq[String](expected, _items)
    _h.complete(true)

class \nodoc\ iso _TestExpansionFailure is pt.UnitTest
  fun name(): String => "expansion/failures"

  fun apply(h: pt.TestHelper) ? =>
    let path = _Split[String, String](_Words(), _Observed(_Trace(h)), 3)
    let apply_error: _Driver = _Driver(path.bind(_Write[String](_Text)))
    _Drain(
      h, apply_error, "error", [], "stage 1 / Observe / computation failed")?
    let next_error: _Driver = _Driver(path.bind(_Write[String](_Text)))
    _Drain(h, next_error, "a!b", ["a"], "stage 1 / Observe / iterator failed")?
    let zero = _Split[String, String](_Words(), _Parts, 2)
    let suppressed: _Driver = _Driver(zero.bind(_Write[String](_Text)))
    _Drain(h, suppressed, ",x", ["x"])?
    let one = _Split[String, String](_Words(), _Parts, 1)
    let limited: _Driver = _Driver(one.bind(_Write[String](_Text)))
    _Drain(h, limited, ",x", [], "stage 1 / Parts / output limit 1")?

primitive \nodoc\ _Nulls
  fun name(): String => "Nulls"

  fun apply(input: String): Iterator[None] =>
    let items: Array[None] val = [None; None]
    items.values()

primitive \nodoc\ _Arrays
  fun name(): String => "Arrays"

  fun apply(input: None): Iterator[Array[U8] val] =>
    let items: Array[Array[U8] val] val = [[]; [1; 2]]
    items.values()
