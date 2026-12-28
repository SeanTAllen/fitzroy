use buffered = "buffered"
use pt = "pony_test"

primitive \nodoc\ _CutByte
  fun decode(data: _Bytes): U8 ? => data(0)?

primitive \nodoc\ _CutFinal is Codec[U8]
  fun schema(): String => "final"

  fun encode(value: U8, writer: buffered.Writer): Array[ByteSeq] val =>
    ["final"; [value]]

  fun decode(data: _Bytes): U8 ? => error

class \nodoc\ val _CutWire is Codec[U8]
  let _failure: String

  new val create(failure: String = "") => _failure = failure

  fun schema(): String => "transfer"

  fun encode(value: U8, writer: buffered.Writer): Array[ByteSeq] val ? =>
    if _failure == "encode" then error end
    ["wire"; [value]]

  fun decode(data: _Bytes): U8 ? =>
    if (_failure == "decode") or (data.size() != 5) or
      (String.from_array(data.trim(0, 4)) != "wire")
    then
      error
    end
    data(4)?

class \nodoc\ iso _TestCutCodecs is pt.UnitTest
  fun name(): String => "committed/cuts/codecs"

  fun apply(h: pt.TestHelper) ? =>
    let src = ReplaySourceConfig[U8](_CutByte, "127.0.0.1", 0, "s")
    let pipe = Fitzroy.replay_source[U8]("Input", src)
    let app =
      Fitzroy.to_committed_sink[U8](pipe, _CutFinal, _TestDeclaration.id())
    let empty = _Registrations
    let reg = _Registered[U8](_CutWire)
    let codecs = empty.push(reg)
    h.assert_eq[String]("input / missing codec", app._routes(empty) as String)
    let invalid = _TestDeclaration(where stream = "")
    h.assert_eq[String]("empty stream id", invalid._routes(empty) as String)
    let blank = _Registered[U8](_Sample[U8]("", 0))
    let clash = _Registered[U16](_Sample[U16]("transfer", 0))
    h.assert_eq[String](
      "empty codec schema / registration 1",
      app._routes(empty.push(blank)) as String)
    h.assert_eq[String](
      "duplicate codec for type / transfer / transfer",
      app._routes(codecs.push(reg)) as String)
    h.assert_eq[String](
      "duplicate codec schema / transfer",
      app._routes(codecs.push(clash)) as String)

    let routes = app._routes(codecs) as _CommittedRoutes
    h.assert_eq[USize](1, routes.preferred())
    h.assert_eq[USize](3, routes.edges.size())
    let expected: Array[String] val = ["A"; "wireA"; "finalA"]
    let local = _CutRun.local(app)?
    local.run("A")? as None
    local.check(h, [(41, "finalA")], "local")?
    for i in routes.edges.keys() do
      let pair = _CutRun.pair(routes, i)?
      pair.run("A")? as None
      pair.check(h, local.records, routes.edges(i)?.label())?
      let wire = _Record(pair.transfers(0)?, 1, 40, false, 40, 9)?
      h.assert_eq[String](expected(i)?, String.from_array(wire.body))
    end

    for fault in ["encode"; "decode"].values() do
      let bad = empty.push(_Registered[U8](_CutWire(fault)))
      let run = _CutRun.pair(app._routes(bad) as _CommittedRoutes, 1)?
      let dest = run.listener as _Driver
      let phase = if fault == "encode" then "encoding" else "decoding" end
      h.assert_eq[String](
        "peer / decoded input / value " + phase + " failed",
        run.run("A")? as String)
      h.assert_eq[Bool](fault == "encode", run.source.stopped())
      h.assert_true(run.source.blocked())
      h.assert_eq[Bool](fault == "decode", dest.stopped())
      h.assert_eq[U64](40, run.source.completed())
      h.assert_eq[U64](0, dest.completed())
      h.assert_eq[USize](0, run.records.size())
    end
