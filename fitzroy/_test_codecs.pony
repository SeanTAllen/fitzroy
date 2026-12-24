use buffered = "buffered"
use pt = "pony_test"
use time = "time"

class \nodoc\ iso _TestRegistrations is pt.UnitTest
  fun name(): String => "codecs/registrations"

  fun apply(h: pt.TestHelper) ? =>
    let base = _CodecApp[String]("test")
    let left = base.with_codec(_Sample[U32]("first", 1))
    let right = base.with_codec(_Sample[U32]("second", 2))
    base._edges() as Array[_Edge] val
    left._edges() as Array[_Edge] val
    right._edges() as Array[_Edge] val
    h.assert_eq[String](
      "duplicate codec for type / first / different",
      left.with_codec(_Sample[U32]("different", 3))._edges() as String)
    h.assert_eq[String](
      "duplicate codec schema / first",
      left.with_codec(_Sample[U16]("first", 0))._edges() as String)
    h.assert_eq[String](
      "empty codec schema / registration 2",
      left.with_codec(_Sample[U16]("", 0))._edges() as String)
    h.assert_eq[String](
      "duplicate codec for type / fitzroy/bytes/1 / fitzroy/bytes/1",
      base.with_codec(_BytesCodec)._edges() as String)
    h.assert_eq[String](
      "duplicate codec for type / fitzroy/string/1 / fitzroy/string/1",
      base.with_codec(_StringCodec)._edges() as String)
    h.assert_eq[String](
      "duplicate codec schema / fitzroy/bytes/1",
      base.with_codec(_Sample[U16]("fitzroy/bytes/1", 0))._edges() as String)

    let app = _CodecApp[U32](1)
    h.assert_eq[String]("input / missing codec", app._edges() as String)
    let one = app.with_codec(_Sample[U32]("one", 1))
    let two = app.with_codec(_Sample[U32]("two", 2))
    let edges = one._edges() as Array[_Edge] val
    h.assert_eq[String]("one", edges(1)?.schema)
    h.assert_eq[U32](1, edges(1)?.codec[U32]()?.decode([])?)
    let other = two._edges() as Array[_Edge] val
    h.assert_eq[U32](2, other(1)?.codec[U32]()?.decode([])?)
    h.assert_eq[String]("input / missing codec", app._edges() as String)

class \nodoc\ iso _TestTypedLookup is pt.UnitTest
  fun name(): String => "codecs/type-matching"

  fun apply(h: pt.TestHelper) ? =>
    let union = _CodecApp[(String | U64)]("x")
      .with_codec[(U64 | String)](_Wide)
    let edges = union._edges() as Array[_Edge] val
    h.assert_eq[String]("wide", edges(1)?.schema)
    let codec = edges(1)?.codec[(String | U64)]()?
    h.assert_eq[String]("x", codec.decode([])? as String)
    try
      edges(1)?.codec[String]()?
      h.fail("matched a member of the union")
    end
    let both = union.with_codec(_Sample[(String | U64)]("union", "x"))
    h.assert_eq[String](
      "duplicate codec for type / wide / union", both._edges() as String)
    let partial = _CodecApp[(U64 | String)]("x")
      .with_codec(_Sample[U64]("number", 0))
    h.assert_eq[String]("input / missing codec", partial._edges() as String)

    let pair = _CodecApp[(String, U64)](("a", 7))
      .with_codec(_Sample[(U64, String)]("backwards", (7, "a")))
    h.assert_eq[String]("input / missing codec", pair._edges() as String)
    let exact = pair.with_codec(_Sample[(String, U64)]("pair", ("a", 7)))
    let pairs = exact._edges() as Array[_Edge] val
    h.assert_eq[String]("pair", pairs(1)?.schema)
    let custom = _CodecApp[_First](_First)
      .with_codec(_Sample[_Second]("other", _Second))
    h.assert_eq[String]("input / missing codec", custom._edges() as String)

class \nodoc\ val _First
  let count: U64 = 0

class \nodoc\ val _Second
  let count: U64 = 0

primitive \nodoc\ _Wide
  fun schema(): String => "wide"

  fun encode(input: Any val, writer: buffered.Writer): Array[ByteSeq] val => []

  fun decode(data: Array[U8] val): String => "x"

primitive \nodoc\ _CodecApp
  fun apply[A: Any val](value: A): Application =>
    let sample = _Sample[A]("fixture", value)
    let input = TCPSourceConfig[A].u32_be(sample, "::1", 0)
    let output = TCPSinkConfig[A](sample, "::1", 1)
    Fitzroy.source[A]("Input", input).to_sink(output)

class \nodoc\ val _Sample[A: Any val] is Codec[A]
  let _name: String
  let _value: A

  new val create(name: String, value: A) =>
    _name = name
    _value = value

  fun schema(): String => _name
  fun decode(data: Array[U8] val): A => _value

  fun encode(input: A, writer: buffered.Writer): Array[ByteSeq] val => []

  fun apply(input: A, writer: buffered.Writer): Array[ByteSeq] val => []

class \nodoc\ iso _TestEdgeOrder is pt.UnitTest
  fun name(): String => "codecs/edges"

  fun apply(h: pt.TestHelper) ? =>
    let first = _Split[String, None](_Words(), _Nulls, 2)
    let second =
      _Via[None, Array[U8] val, _Counter](first, _UnitKey, _Collect, 1)
    let sink = TCPSinkConfig[Array[U8] val](_Length, "::1", 1)
    let app = Pipeline[Array[U8] val]._from("Input", second).to_sink(sink)
    h.assert_eq[String](
      "stage 1 / " + _Nulls.name() + " / missing codec", app._edges() as String)
    let later = _Split[None, Array[U8] val](first, _Arrays, 1)
    let split = Pipeline[Array[U8] val]._from("Input", later).to_sink(sink)
    h.assert_eq[String](
      "stage 1 / " + _Nulls.name() + " / missing codec",
      split._edges() as String)
    let full = app.with_codec(_Sample[None]("nothing", None))
    let edges = full._edges() as Array[_Edge] val
    h.assert_is[_Kind](_Body, edges(0)?.kind)
    h.assert_is[_Kind](_Decoded, edges(1)?.kind)
    let split_stage = edges(2)?.kind as _Computed
    h.assert_eq[String](_Nulls.name(), split_stage.name)
    h.assert_eq[USize](2, split_stage.limit)
    h.assert_is[_Kind](_Selected, edges(3)?.kind)
    let keyed = edges(4)?.kind as _Computed
    h.assert_eq[String](_Collect.name(), keyed.name)
    h.assert_eq[USize](1, keyed.limit)
    h.assert_is[_Kind](_Encoded, edges(5)?.kind)
    let bytes = "fitzroy/bytes/1"
    let ids: Array[String] val =
      [bytes; "fitzroy/string/1"; "nothing"; "nothing"; bytes; bytes]
    h.assert_eq[USize](6, edges.size())
    for (i, edge) in edges.pairs() do
      h.assert_eq[String](ids(i)?, edge.schema)
    end

    let last = _Via[String, None, _Counter](_Words(), _Word, _ProduceNone, 1)
    let out = TCPSinkConfig[None](_Sample[None]("fixture", None), "::1", 1)
    let missing = Pipeline[None]._from("Input", last).to_sink(out)
    h.assert_eq[String](
      "stage 1 / Nothing / missing codec", missing._edges() as String)

class \nodoc\ iso _TestBuiltinCodecs is pt.UnitTest
  fun name(): String => "codecs/builtins"

  fun apply(h: pt.TestHelper) ? =>
    let edges = _CodecApp[String]("")._edges() as Array[_Edge] val
    let bytes = edges(0)?.codec[Array[U8] val]()?
    let text = edges(1)?.codec[String]()?
    let samples: Array[String] val = [""; "a"; String.from_array([0; 255])]
    for sample in samples.values() do
      let data = sample.array()
      let binary = bytes.encode(data, buffered.Writer)?
      let strings = text.encode(sample, buffered.Writer)?
      h.assert_eq[USize](1, binary.size())
      h.assert_eq[USize](1, strings.size())
      h.assert_true(binary(0)? is data)
      h.assert_true(bytes.decode(data)? is data)
      h.assert_true(strings(0)? is sample)
      h.assert_eq[String](sample, text.decode(data)?)
    end

class \nodoc\ iso _TestSchemaCalls is pt.UnitTest
  fun name(): String => "codecs/schema-calls"

  fun apply(h: pt.TestHelper) ? =>
    h.long_test(time.Nanos.from_seconds(5))
    let calls = _SchemaCalls(h)
    let app = _app(calls, 1, 1)
    _app(calls, 0, 1)._edges() as String
    _app(calls, 1, 0)._edges() as String
    calls.check(0)
    let edges = app._edges() as Array[_Edge] val
    h.assert_eq[USize](6, edges.size())
    calls.check(1)
    app._edges() as Array[_Edge] val
    calls.check(2)

  fun _app(calls: _SchemaCalls, outputs: USize, keys: USize): Application =>
    let input = TCPSourceConfig[None].u32_be(_Sample[None]("x", None), "::1", 0)
    let path = _Start[None](input)
    let step = _Split[None, None](path, _OnceNone, outputs)
    let stage =
      _Via[None, Array[U8] val, _Counter](step, _UnitKey, _Collect, keys)
    let sink = TCPSinkConfig[Array[U8] val](_Length, "::1", 1)
    Pipeline[Array[U8] val]._from("Input", stage).to_sink(sink)
      .with_codec[None](_CountSchema(calls))

primitive \nodoc\ _OnceNone
  fun name(): String => "Once"

  fun apply(input: None): Iterator[None] => [as None: None].values()

class \nodoc\ val _CountSchema
  let _calls: _SchemaCalls

  new val create(calls: _SchemaCalls) => _calls = calls

  fun schema(): String =>
    _calls.called()
    "unit"

  fun encode(input: None, writer: buffered.Writer): Array[ByteSeq] val => []
  fun decode(data: Array[U8] val): None => None

actor \nodoc\ _SchemaCalls
  let _h: pt.TestHelper
  var _count: USize = 0

  new create(h: pt.TestHelper) => _h = h

  be called() => _count = _count + 1

  be check(expected: USize) =>
    _h.assert_eq[USize](expected, _count)
    if expected == 2 then _h.complete(true) end
