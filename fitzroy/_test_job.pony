use buffered = "buffered"
use pt = "pony_test"
use time = "time"

class \nodoc\ iso _TestJob is pt.UnitTest
  fun name(): String => "protocol/job"

  fun apply(h: pt.TestHelper) ? =>
    let app = _CodecApp[String]("a")
    let job = app._job("A", "1") as _Job
    let start: _Bytes = [0x9e; 1; 0xc4; 1; 'A'; 0xc4; 1; '1'; 0xc4; 5]
    let addresses: _Bytes =
      [ 0xc4; 3; ':'; ':'; '1'; 0; 0xc4; 3; ':'; ':'; '1'; 1
        0; 4; 1; 1; 0; 0x93 ]
    let body: _Bytes = [0x93; 1; 0; 0xc4; 15]
    let decoded: _Bytes = [0x93; 2; 0; 0xc4; 16]
    let output: _Bytes = [0x93; 5; 0; 0xc4; 15]
    let expected =
      String.from_array(
        _Join(
          [ start; "Input"; addresses
            body; "fitzroy/bytes/1"
            decoded; "fitzroy/string/1"
            output; "fitzroy/bytes/1" ]))
    h.assert_eq[String](expected, job.description)
    let other = _CodecApp[String]("a").with_codec(_Sample[U32]("extra", 0))
    h.assert_eq[String](expected, (other._job("A", "1") as _Job).description)
    h.assert_eq[String](
      "empty application revision", app._job("A", "") as String)
    h.assert_eq[String](
      "input / missing codec", _CodecApp[U32](0)._job("A", "1") as String)
    let base = _CodecApp[U32](0)
    let first = base.with_codec(_Sample[U32]("a", 0))
      .with_codec(_Sample[U8]("b", 0))
    let reversed = base.with_codec(_Sample[U8]("b", 0))
      .with_codec(_Sample[U32]("a", 0))
    let changed = base.with_codec(_Sample[U32]("b", 0))
    let sample = (first._job("A", "1") as _Job).description
    h.assert_eq[String](sample, (reversed._job("A", "1") as _Job).description)
    h.assert_ne[String](sample, (changed._job("A", "1") as _Job).description)
    let local = app._job("A", "r\x001") as _Job
    let matching = other._job("A", "r\x001") as _Job
    let mismatch = other._job("A", "r\x002") as _Job
    h.assert_eq[USize](local.description.size(), mismatch.description.size())
    let hello = _Join(_Signals.encode(_Hello, local)?).trim(4)
    h.assert_true(_Signals.decode(hello, matching)? is _Hello)
    h.assert_true(_Signals.decode(hello, mismatch)? is _Mismatch)
    _endpoints(h, expected)?
    _stages(h)?
    _size(h, app, expected.size())?
    _outputs(h)?

  fun _outputs(h: pt.TestHelper) ? =>
    let src = Pipeline[String]._from("Input", _Words())
    let first = TCPSinkConfig[String](_Text, "::1", 1)
    let second = TCPSinkConfig[String](_Text, "::1", 2)
    let third = TCPSinkConfig[String](_Text, "::1", 3)
    let both = Fitzroy.to_sinks[String](src, first, [second])
    let changed = Fitzroy.to_sinks[String](src, first, [third])
    let job = both._job("A", "1") as _Job
    let other = changed._job("A", "1") as _Job
    let hello = _Join(_Signals.encode(_Hello, job)?).trim(4)
    h.assert_true(_Signals.decode(hello, job)? is _Hello)
    h.assert_true(_Signals.decode(hello, other)? is _Mismatch)
    _size(h, both, job.description.size())?

  fun _endpoints(h: pt.TestHelper, expected: String) ? =>
    let cases: Array[Application] val =
      [ _app("Input\x00")
        _app(where host = "127.0.0.1")
        _app(where port = 1)
        _app(where destination = "127.0.0.1")
        _app(where service = 2)
        _app(where header = 4) ]
    for app in cases.values() do
      h.assert_ne[String](expected, (app._job("A", "1") as _Job).description)
    end
    let framed = _app(where header = 4)._job("A", "1") as _Job
    let two = _app(where header = 2)._job("A", "1") as _Job
    h.assert_ne[String](framed.description, two.description)
    let app = _app()
    h.assert_ne[String](expected, (app._job("A\x00", "1") as _Job).description)
    h.assert_ne[String](expected, (app._job("A", "2") as _Job).description)
    h.assert_eq[String](
      "expected numeric source IP address",
      _app(where host = "name")._job("A", "1") as String)
    h.assert_eq[String](
      "expected numeric sink IP address",
      _app(where destination = "")._job("A", "1") as String)
    h.assert_eq[String](
      "sink port must be nonzero",
      _app(where service = 0)._job("A", "1") as String)
    h.assert_eq[String](
      "header size must be 1 to 1048576",
      _app(where header = 0)._job("A", "1") as String)

  fun _app(
    source: String = "Input",
    host: String = "::1",
    port: U16 = 0,
    destination: String = "::1",
    service: U16 = 1,
    header: (USize | None) = None)
    : Application
  =>
    let input =
      match header
      | let size: USize =>
        TCPSourceConfig[String].framed(_Fixed(size, 0), host, port)
      else
        TCPSourceConfig[String].u32_be(_Word, host, port)
      end
    let output = TCPSinkConfig[String](_Text, destination, service)
    Fitzroy.source[String](source, input).to_sink(output)

  fun _stages(h: pt.TestHelper) ? =>
    let input = TCPSourceConfig[String].u32_be(_Word, "::1", 0)
    let output = TCPSinkConfig[String](_Text, "::1", 1)
    let start = Fitzroy.source[String]("Input", input)
    let keyed = start.key_by(_Word).to[String, _Counter](_Count, 3)
    let other = start.key_by(_Word).to[String, _Counter](_Count, 4)
    let split = start.to[String](_Named("Count"), 3)
    let first = keyed.to_sink(output)._job("A", "1") as _Job
    let second = split.to_sink(output)._job("A", "1") as _Job
    let receiver = _Driver(second.routes.receiver(2)?)
    h.assert_eq[String](
      "peer / invalid transfer / stage 1 result", receiver.start([]) as String)
    // The placement follows the policy version and precedes the stage count.
    h.assert_eq[U8](2, first.description(30)?)
    h.assert_eq[U8](1, second.description(30)?)
    h.assert_ne[String](first.description, second.description)
    let sample = keyed.to[String](_Named("Next"), 4).to_sink(output)
    _mixed(h, (sample._job("A", "1") as _Job).description)
    let mixed = keyed.to[String](_Named("Count"), 3)
    let expected = mixed.to_sink(output)._job("A", "1") as _Job
    let same = keyed.to[String](_Named("Count"), 3).to_sink(output)
    h.assert_eq[String](
      expected.description, (same._job("A", "1") as _Job).description)
    let paths: Array[Pipeline[String]] val =
      [ other.to[String](_Named("Count"), 3)
        keyed.to[String](_Named("Count"), 4)
        keyed.to[String](_Named(String.from_array([0; 255])), 3)
        split.key_by(_Word).to[String, _Counter](_Count, 3)
        mixed.to[String](_Named("Count"), 3)
        keyed ]
    for path in paths.values() do
      let job = path.to_sink(output)._job("A", "1") as _Job
      h.assert_ne[String](expected.description, job.description)
    end

  fun _mixed(h: pt.TestHelper, description: String) =>
    // Two stages and six edges after the placement index.
    let start: _Bytes = [2; 0x96; 0x93; 1; 0; 0xc4; 15]
    let decoded: _Bytes = [0x93; 2; 0; 0xc4; 16]
    let selected: _Bytes = [0x93; 3; 1; 0xc4; 16]
    let keyed: _Bytes = [0x95; 4; 1; 0xc4; 16]
    let first: _Bytes = [0xc4; 5; 'C'; 'o'; 'u'; 'n'; 't'; 3]
    let split: _Bytes = [0x95; 4; 2; 0xc4; 16]
    let second: _Bytes = [0xc4; 4; 'N'; 'e'; 'x'; 't'; 4]
    let encoded: _Bytes = [0x93; 5; 0; 0xc4; 15]
    let bytes = "fitzroy/bytes/1"
    let text = "fitzroy/string/1"
    let expected =
      _Join(
        [ start; bytes; decoded; text; selected; text; keyed; text
          first; split; text; second; encoded; bytes ])
    h.assert_array_eq[U8](expected, description.array().trim(31))

  fun _size(h: pt.TestHelper, app: Application, size: USize) ? =>
    // The one-byte revision uses bin8. A large revision uses bin32.
    let revision: String val = "x".repeat_str((1_048_576 - size) - 2)
    let full = app._job("A", revision) as _Job
    h.assert_eq[USize](1_048_576, full.description.size())
    h.assert_eq[String](
      "job description too large", app._job("A", revision + "x") as String)
    let hello = _Signals.encode(_Hello, full)?
    let frames = _Frames(_Wire.limit())
    for chunk in hello.values() do frames.append(chunk) end
    let bytes = frames.next() as _Bytes
    h.assert_true(frames.empty())
    h.assert_true(_Signals.decode(bytes, full)? is _Hello)
    let smaller = app._job("A", "1") as _Job
    h.assert_true(_Signals.decode(bytes, smaller)? is _Mismatch)

class \nodoc\ val _Named
  let _name: String

  new val create(name': String) => _name = name'
  fun name(): String => _name
  fun apply(input: String): Iterator[String] => [as String: input].values()

class \nodoc\ iso _TestJobCalls is pt.UnitTest
  fun name(): String => "protocol/callbacks"

  fun apply(h: pt.TestHelper) ? =>
    h.long_test(time.Nanos.from_seconds(5))
    let calls = _JobCalls(h)
    let handler = _Settings(calls)
    let input = TCPSourceConfig[U32].framed(handler, "::1", 0)
    let output = TCPSinkConfig[U32](_Sample[U32]("value", 1), "::1", 1)
    let app = Fitzroy.source[U32]("Input", input)
      .to[U32](handler, 1)
      .key_by(_KeyNumber)
      .to[U32, _Counter](_KeySettings(calls), 5)
      .to_sink(output)
      .with_codec[U32](handler)
    let job = app._job("A", "1") as _Job
    _Signals.decode(_Join(_Signals.encode(_Hello, job)?).trim(4), job)?
    let routes = job.routes
    let i = routes.preferred()
    let sender = routes.sender(i)?
    let receiver = _Driver(routes.receiver(i)?)
    let zero: _Bytes = [0; 0; 0; 0]
    h.assert_eq[String](
      "stage 1 / identity / computation failed",
      _RunFrame(sender, zero, receiver)?)
    let data: _Bytes = [0; 0; 0; 1]
    h.assert_eq[String](
      "stage 2 / keyed / computation failed",
      _RunFrame(routes.sender(i)?, data, _Driver(routes.receiver(i)?))?)
    calls.check()

class \nodoc\ val _Settings
  let _calls: _JobCalls

  new val create(calls: _JobCalls) => _calls = calls

  fun header_length(): USize =>
    _calls.header()
    1

  fun name(): String =>
    _calls.stage()
    "identity"

  fun schema(): String =>
    _calls.schema()
    "u32"

  fun apply(input: U32): Iterator[U32] ? =>
    if input == 0 then error end
    [as U32: input].values()

  fun payload_length(data: Array[U8] iso): USize => data.size()

  fun decode(data: _Bytes): U32 ? =>
    let raw = data.read_u32(0)?
    ifdef littleendian then raw.bswap() else raw end

  fun encode(input: U32, writer: buffered.Writer): Array[ByteSeq] val =>
    writer.u32_be(input)
    writer.done()

class \nodoc\ val _KeySettings
  let _calls: _JobCalls

  new val create(calls: _JobCalls) => _calls = calls

  fun name(): String =>
    _calls.keyed()
    "keyed"

  fun initial_state(): _Counter => _Counter
  fun apply(input: U32, state: _Counter): U32 ? => error

primitive \nodoc\ _KeyNumber
  fun apply(input: U32): String => input.string()

actor \nodoc\ _JobCalls
  let _h: pt.TestHelper
  var _headers: USize = 0
  var _schemas: USize = 0
  var _stages: USize = 0
  var _keyed: USize = 0

  new create(h: pt.TestHelper) => _h = h

  be header() => _headers = _headers + 1
  be schema() => _schemas = _schemas + 1
  be keyed() => _keyed = _keyed + 1
  be stage() => _stages = _stages + 1

  be check() =>
    _h.assert_eq[USize](1, _headers)
    _h.assert_eq[USize](1, _schemas)
    _h.assert_eq[USize](1, _stages)
    _h.assert_eq[USize](1, _keyed)
    _h.complete(true)
