use buffered = "buffered"
use pt = "pony_test"
use time = "time"

class \nodoc\ iso _TestState is pt.UnitTest
  fun name(): String => "state/bindings"

  fun apply(h: pt.TestHelper) ? =>
    let path = _Tally(_Words(), 3)
    let chain = _Tally(path, 2)
    let left = chain.bind(_Write[String](_Text))
    let right = chain.bind(_Write[String](_Text))
    let branch = path.bind(_Write[String](_Text))

    // Count occurrences of each word, then occurrences of each count.
    _Value(h, left("a".array(), 1), "1")
    _Value(h, left("a".array(), 1), "1")
    _Value(h, left("b".array(), 1), "2")
    _Value(h, right("b".array(), 1), "1")
    _Value(h, branch("a".array(), 1), "1")
    _Value(h, right("a".array(), 1), "2")
    h.assert_eq[String](
      "stage 2 / Count / key limit 2", left("a".array(), 1) as String)
    let bad = _Tally(_Tally(_Words(), 0), 1)
    h.assert_eq[String](
      "stage 1 / Count / max_keys must be positive", bad.issue() as String)
    h.assert_eq[String](
      "stage 2 / Count / max_keys must be positive",
      _Tally(path, 0).issue() as String)

    h.for_all[U64](recover pt.Generators.u64() end)(
      {(bits, check) =>
        let keys: Array[String] val = [""; "x"; "X"; "x\x00"]
        let counts = Array[USize].init(0, 4)
        let bound = _Tally(_Words(), 4).bind(_Write[String](_Text))
        var stream = bits
        var i: USize = 0
        while i < 32 do
          let id = (stream and 3).usize()
          try
            let key = keys(id)?
            let count = counts(id)? + 1
            counts(id)? = count
            _Value(check, bound(key.array(), 1), count.string())
          else
            check.fail("invalid model index")
          end
          i = i + 1
          stream = stream >> 2
        end
      })?

primitive \nodoc\ _Words
  fun apply(): _Path[String] =>
    _Start[String](TCPSourceConfig[String].u32_be(_Word, "::1", 0))

primitive \nodoc\ _Word
  fun decode(data: Array[U8] val): String => String.from_array(data)
  fun apply(word: String): String => word

primitive \nodoc\ _Text
  fun apply(text: String, writer: buffered.Writer): Array[ByteSeq] val =>
    [text]

primitive \nodoc\ _Value
  fun apply(
    h: (pt.TestHelper | pt.PropertyHelper),
    output: _Result,
    expected: String)
  =>
    match \exhaustive\ output
    | _SkipWindow => h.fail("missing window result")
    | let _: _Batch => h.fail("unexpected sink group")
    | let buffers: Array[ByteSeq] val =>
      h.assert_eq[USize](1, buffers.size())
      try h.assert_eq[String](expected, buffers(0)? as String)
      else h.fail("missing text")
      end
    | let reason: String => h.fail(reason)
    | let pending: _Pending => h.fail("unexpected pending work")
    end

primitive \nodoc\ _Tally
  fun apply(prev: _Path[String], max: USize): _Path[String] =>
    _Via[String, String, _Counter](prev, _Word, _Count, max)

class \nodoc\ _Counter
  var value: USize = 0

primitive \nodoc\ _Count
  fun name(): String => "Count"
  fun initial_state(): _Counter => _Counter

  fun apply(word: String, state: _Counter): String =>
    state.value = state.value + 1
    state.value.string()

class \nodoc\ iso _TestStateCalls is pt.UnitTest
  fun name(): String => "state/callbacks"

  fun apply(h: pt.TestHelper) ? =>
    h.long_test(time.Nanos.from_seconds(5))
    let calls = _Calls(h)
    let path =
      _Via[String, String, _Counter](_Words(), _Word, _Observe(calls), 1)
    let bound = path.bind(_Write[String](_Text))
    let payload = bound("first".array(), 1) as Array[ByteSeq] val
    let send: _Send = _Send
    let socket = _ScriptedSender(send, payload)
    h.assert_true(send.offer(payload, socket))
    h.assert_true(send.flush(socket))
    h.assert_true(send.sent(1, socket))
    h.assert_eq[USize](2, socket.attempts)
    h.assert_eq[String](
      "stage 1 / Checked / key limit 1", bound("second".array(), 1) as String)

    let failing = path.bind(_Write[String](_Text))
    _Value(h, failing("key".array(), 1), "1")
    h.assert_eq[String](
      "stage 1 / Checked / computation failed",
      failing("key".array(), 1) as String)
    calls.check()

class \nodoc\ val _Observe
  let _calls: _Calls

  new val create(calls: _Calls) => _calls = calls

  fun name(): String => "Checked"

  fun initial_state(): _Counter =>
    _calls.created()
    _Counter

  fun apply(word: String, state: _Counter): String ? =>
    _calls.applied()
    if state.value > 0 then error end
    _Count(word, state)

actor \nodoc\ _Calls
  let _h: pt.TestHelper
  var _created: USize = 0
  var _applied: USize = 0

  new create(h: pt.TestHelper) => _h = h

  be created() => _created = _created + 1
  be applied() => _applied = _applied + 1

  be check() =>
    _h.assert_eq[USize](2, _created)
    _h.assert_eq[USize](3, _applied)
    _h.complete(true)

class \nodoc\ iso _TestSingleResult is pt.UnitTest
  fun name(): String => "state/single-result"

  fun apply(h: pt.TestHelper) =>
    let first = _Via[String, None, _Counter](_Words(), _Word, _ProduceNone, 2)
    let second =
      _Via[None, Array[U8] val, _Counter](first, _UnitKey, _Collect, 1)
    let bound = second.bind(_Write[Array[U8] val](_Length))
    _Value(h, bound("a".array(), 1), "0")
    _Value(h, bound("b".array(), 1), "2")

primitive \nodoc\ _ProduceNone
  fun name(): String => "Nothing"
  fun initial_state(): _Counter => _Counter
  fun apply(word: String, state: _Counter): None => None

primitive \nodoc\ _Collect
  fun name(): String => "Collect"
  fun initial_state(): _Counter => _Counter

  fun apply(input: None, state: _Counter): Array[U8] val =>
    state.value = state.value + 1
    if state.value == 1 then [] else [1; 2] end

primitive \nodoc\ _Length
  fun apply(data: Array[U8] val, writer: buffered.Writer): Array[ByteSeq] val =>
    [data.size().string()]

primitive \nodoc\ _UnitKey
  fun apply(input: None): String => ""
