use buffered = "buffered"
use pt = "pony_test"
use time = "time"

class \nodoc\ iso _TestRoutes is pt.UnitTest
  fun name(): String => "workers/every-edge"

  fun apply(h: pt.TestHelper) ? =>
    let parts = _Nested(7)
    let path = _Tally(parts, 3)
    let sink = TCPSinkConfig[String](_Text, "::1", 1)
    let app = Pipeline[String]._from("Input", path).to_sink(sink)
    let plan = app._prepare() as _Routes
    h.assert_eq[USize](1, plan.preferred())
    let local: _Driver = _Driver(path.bind(_Write[String](_Text)))
    let inputs: Array[String] val = ["a,ba"; ""; "ab,ac"; "caa,abac"]
    let outputs: Array[String] val = ["112"; ""; "3241"; "2567383"]
    // The empty frame produces no parts. Each other frame produces two.
    let transfers: Array[U64] val = [4; 4; 6; 14; 14; 14; 14]
    h.assert_eq[USize](transfers.size(), plan.edges.size())
    for (i, text) in inputs.pairs() do
      h.assert_eq[String](outputs(i)?, _RunFrame(local, text.array())?)
    end
    for i in plan.edges.keys() do
      let left = plan.sender(i)?
      let right = _Driver(plan.receiver(i)?)
      for (j, text) in inputs.pairs() do
        let result = _RunFrame(left, text.array(), right)?
        h.assert_eq[String](outputs(j)?, result, "edge " + i.string())
      end
      h.assert_eq[U64](4, left.records())
      h.assert_eq[U64](transfers(i)?, right.records())
    end

    let counts = Pipeline[String]._from("Input", _Tally(_Words(), 3))
    let keyed = counts.to_sink(sink)._prepare() as _Routes
    h.assert_eq[USize](2, keyed.preferred())
    let first = keyed.sender(2)?
    let second = _Driver(keyed.receiver(2)?)
    let binary = String.from_array([255; 0])
    h.assert_eq[String]("1", _RunFrame(first, [], second)?)
    h.assert_eq[String]("1", _RunFrame(first, binary.array(), second)?)
    let short: _Bytes = [255]
    h.assert_eq[String]("1", _RunFrame(first, short, second)?)
    h.assert_eq[String]("2", _RunFrame(first, [], second)?)
    h.assert_eq[String]("2", _RunFrame(first, binary.array(), second)?)
    h.assert_eq[String]("2", _RunFrame(first, short, second)?)

    let nulls = _Split[String, None](_Words(), _Nulls, 2)
    let arrays = _Split[None, _Bytes](nulls, _Arrays, 4)
    let length = TCPSinkConfig[_Bytes](_Length, "::1", 1)
    let values = Pipeline[_Bytes]._from("Input", arrays).to_sink(length)
      .with_codec(_Sample[None]("nothing", None))
    let route = values._prepare() as _Routes
    for i in route.edges.keys() do
      h.assert_eq[String](
        "0202", _RunFrame(route.sender(i)?, [], _Driver(route.receiver(i)?))?)
    end

primitive \nodoc\ _RunFrame
  fun apply(
    driver: _Driver,
    input: _Bytes,
    receiver: (_Driver | None) = None,
    max_turns: USize = 100)
    : String ?
  =>
    let result = recover trn String end
    var action = driver.start(input)
    var turns: USize = 0
    while true do
      turns = turns + 1
      if turns > max_turns then error end
      match \exhaustive\ action
      | let _: _Batch => error
      | let out: Array[ByteSeq] val =>
        match receiver
        | let other: _Driver =>
          if (not driver.blocked()) or (driver.resume() isnt None) then
            error
          end
          let frames = _Frames(_Wire.limit())
          for chunk in out.values() do frames.append(chunk) end
          let data = frames.next() as _Bytes
          if not frames.empty() then error end
          result.append(_RunFrame(other, data where max_turns = max_turns)?)
          if other.blocked() then break end
        else
          for chunk in out.values() do
            if chunk.size() == 0 then error end
            result.append(chunk)
          end
        end
        if not driver.written() then error end
      | let reason: String =>
        if not driver.blocked() then error end
        result.append(reason)
        break
      | None => None
      end
      if not driver.pending() then break end
      action = driver.resume()
    end
    consume result

class \nodoc\ iso _TestOwnership is pt.UnitTest
  fun name(): String => "workers/ownership"

  fun apply(h: pt.TestHelper) ? =>
    h.long_test(time.Nanos.from_seconds(5))
    let calls = _Owners(h)
    let left = _plan(_Located(calls, "L"))?
    let right = _plan(_Located(calls, "R"))?
    for i in left.edges.keys() do
      let before = left.sender(i)?
      let after = _Driver(right.receiver(i)?)
      h.assert_eq[String]("a1", _RunFrame(before, "a".array(), after)?)
      let raw: _Bytes = [255; 0]
      h.assert_eq[String](
        String.from_array([255; 0; '2']), _RunFrame(before, raw, after)?)
    end
    let bad: _Bytes = [0x96; 1; 1; 1; 3; 0xc4; 1; 'k'; 0xc4; 1; 'x']
    h.assert_eq[String](
      "peer / invalid frame / stage 1 key",
      _Driver(right.receiver(2)?).start(bad) as String)
    calls.check()

  fun _plan(at: _Located): _Routes ? =>
    let input = TCPSourceConfig[String].u32_be(at, "::1", 0)
    let sink = TCPSinkConfig[String](_LocatedOutput(at), "::1", 1)
    let app = Fitzroy.source[String]("Input", input)
      .key_by(_LocatedKey(at))
      .to[String, _Counter](at, 1)
      .to_sink(sink)
    app._prepare() as _Routes

class \nodoc\ val _Located
  let _trace: _Owners
  let _owner: String

  new val create(trace: _Owners, owner: String) =>
    _trace = trace
    _owner = owner

  fun mark() => _trace.mark(_owner)

  fun decode(data: _Bytes): String =>
    mark()
    String.from_array(data)

  fun name(): String => "Count"

  fun initial_state(): _Counter =>
    mark()
    _Counter

  fun apply(input: String, state: _Counter): String =>
    mark()
    input + _Count(input, state)

class \nodoc\ val _LocatedKey
  let _at: _Located

  new val create(at: _Located) => _at = at

  fun apply(input: String): String =>
    _at.mark()
    "fixed"

class \nodoc\ val _LocatedOutput
  let _at: _Located

  new val create(at: _Located) => _at = at

  fun apply(input: String, writer: buffered.Writer): Array[ByteSeq] val =>
    _at.mark()
    [input]

actor \nodoc\ _Owners
  let _h: pt.TestHelper
  embed _trace: String ref = String

  new create(h: pt.TestHelper) => _h = h

  be mark(owner: String) => _trace.append(owner)

  be check() =>
    // The first input on each route also initializes state.
    let expected = "RRRRRRRRR" + "LRRRRLRRR" + "LLRRRLLRR" +
      "LLLLRLLLR" + "LLLLLLLLL"
    _h.assert_eq[String](expected, _trace.clone())
    _h.complete(true)

class \nodoc\ iso _TestRemoteFailure is pt.UnitTest
  fun name(): String => "workers/failure"

  fun apply(h: pt.TestHelper) ? =>
    let sink = TCPSinkConfig[String](_Text, "::1", 1)
    let app = Pipeline[String]._from("Input", _Nested(3)).to_sink(sink)
    let plan = app._prepare() as _Routes
    let left = plan.sender(2)?
    let right = _Driver(plan.receiver(2)?)
    h.assert_eq[String]("abc", _RunFrame(left, "a,bc".array(), right)?)
    h.assert_eq[String](
      "xyzstage 2 / Letters / output limit 3",
      _RunFrame(left, "xy,zw".array(), right)?)
    h.assert_true(left.blocked())
    if not h.assert_true(right.blocked()) then return end
    h.assert_true(right.resume() is None)
    h.assert_false(right.written())
    h.assert_eq[U64](2, left.records())
    h.assert_eq[U64](4, right.records())

    let huge: String val = "h".repeat_str(_Limits.bytes() + 1)
    let path =
      _Via[String, String, _Counter](_Words(), _HugeKey(huge), _Count, 1)
    let keyed = Pipeline[String]._from("Input", path)
      .to[String](_Repeat, 2)
      .to_sink(sink)
    let routes = keyed._prepare() as _Routes
    for i in routes.edges.keys() do
      let reason =
        if i == 2 then "peer / stage 1 key too large"
        else "stage 1 / Count / key too large"
        end
      h.assert_eq[String](
        reason, _RunFrame(routes.sender(i)?, [], _Driver(routes.receiver(i)?))?)
    end
    let local: _Driver = _Driver(path.bind(_Write[String](_Text)))
    h.assert_eq[String]("1", _RunFrame(local, [])?)

    let value = _CodecApp[U16](7)
    h.assert_eq[String]("input / missing codec", value._prepare() as String)
    let bad = value.with_codec[U16](_BadCodec)
    let failing = bad._prepare() as _Routes
    let sender = failing.sender(1)?
    h.assert_eq[String](
      "peer / decoded input / value encoding failed",
      sender.start([]) as String)
    let receiver = _Driver(failing.receiver(1)?)
    let valid: _Bytes = [0x96; 1; 1; 1; 1; 0xc0; 0xc4; 0]
    h.assert_eq[String](
      "peer / decoded input / value decoding failed",
      receiver.start(valid) as String)

class \nodoc\ val _HugeKey
  let _key: String

  new val create(key: String) => _key = key
  fun apply(input: String): String => _key

primitive \nodoc\ _BadCodec
  fun schema(): String => "failing"

  fun encode(input: U16, writer: buffered.Writer): Array[ByteSeq] val ? =>
    error

  fun decode(data: _Bytes): U16 ? => error

class \nodoc\ iso _TestTransferSequence is pt.UnitTest
  fun name(): String => "workers/sequence"

  fun apply(h: pt.TestHelper) ? =>
    let out = TCPSinkConfig[String](_Text, "::1", 1)
    let plan = Pipeline[String]._from("Input", _Words()).to_sink(out)
      ._prepare() as _Routes
    let first: _Bytes = [0x96; 1; 1; 1; 3; 0xc0; 0xc4; 1; 'a']
    let second: _Bytes = [0x96; 1; 1; 2; 3; 0xc0; 0xc4; 1; 'b']
    let third: _Bytes = [0x96; 1; 1; 3; 5; 0xc0; 0xc4; 1; 'c']
    let old: _Bytes = [0x96; 1; 1; 2; 2; 0xc0; 0xc4; 1; 'b']
    h.assert_eq[String](
      "peer / invalid frame / decoded input",
      _Driver(plan.receiver(plan.preferred())?).start(first) as String)
    let split = Pipeline[String]._from("Input", _Words())
      .to[String](_Repeat, 2)
      .to_sink(out)
      ._prepare() as _Routes
    let invalid = "peer / invalid transfer / stage 1 result"
    let head = split.receiver(2)?
    let valid = _Driver(head)
    h.assert_eq[String]("a", _RunFrame(valid, first)?)
    h.assert_eq[String]("b", _RunFrame(valid, second)?)
    h.assert_eq[String]("c", _RunFrame(valid, third)?)
    h.assert_eq[U64](5, head.original_frame())
    let bad: Array[_Bytes] val = [first; third; old]
    for packet in bad.values() do
      let receiver = _Driver(split.receiver(2)?)
      h.assert_eq[String]("a", _RunFrame(receiver, first)?)
      h.assert_eq[String](invalid, _RunFrame(receiver, packet)?)
      h.assert_true(receiver.blocked())
    end

    // Zero external bytes must not strand the sending driver.
    let sender = plan.sender(2)?
    let receiver = _Driver(plan.receiver(2)?)
    h.assert_eq[String]("", _RunFrame(sender, [], receiver)?)
    h.assert_eq[String]("y", _RunFrame(sender, "y".array(), receiver)?)
    h.assert_eq[U64](2, receiver.records())

class \nodoc\ iso _TestWorkerLimits is pt.UnitTest
  fun name(): String => "workers/limits"

  fun apply(h: pt.TestHelper) ? =>
    let input = TCPSourceConfig[USize].u32_be(_Size, "::1", 0)
    let output = TCPSinkConfig[USize](_Buffers, "::1", 1)
    let app = Fitzroy.source[USize]("Input", input).to_sink(output)
      .with_codec[USize](_Excess)
    let routes = app._prepare() as _Routes
    let count: _Bytes = [0; 0; 0]
    let large: _Bytes = [0; 0; 0; 0]
    h.assert_eq[String](
      "peer / too many buffers / decoded input",
      routes.sender(1)?.start(count) as String)
    h.assert_eq[String](
      "peer / record too large / decoded input",
      routes.sender(1)?.start(large) as String)
    h.assert_eq[String](
      "output / too many buffers", routes.sender(2)?.start(count) as String)
    h.assert_eq[String](
      "output / record too large", routes.sender(2)?.start(large) as String)

primitive \nodoc\ _Excess
  fun schema(): String => "oversized"
  fun decode(data: _Bytes): USize => data.size()

  fun encode(input: USize, writer: buffered.Writer): Array[ByteSeq] val =>
    _Buffers(input, writer)
