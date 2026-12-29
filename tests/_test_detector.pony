use buffered = "buffered"
use detector = "../examples/multi_partition_detector"
use pt = "pony_test"
use time = "time"

primitive \nodoc\ _DetectorTests
  fun apply(test: pt.PonyTest) =>
    test(_TestDetector)
    test(_TestHistoryCodec)
    _replay(test)
    let program = "multi_partition_detector"
    let usage: String val =
      "usage: multi_partition_detector SINK_PORT " +
      "[checkpoint DIR EVERY_FRAMES STREAM_ID] [listen|connect PEER_PORT]\n"
    test(_TestStartup.with_args(program, "missing", [], usage))
    test(_TestStartup.with_args(program, "zero", ["0"], usage))
    test(_TestStartup.with_args(program, "peer", ["1"; "connect"; "0"], usage))
    test(_TestStartup.with_args(program, "mode", ["1"; "mode"; "1"], usage))
    for arg in ["0"; "01"; "x"].values() do
      test(
        _TestStartup.with_args(
          program,
          "interval-" + arg,
          ["1"; "checkpoint"; "."; arg; "stream"],
          usage))
    end
    test(
      _TestStartup.with_args(
        program,
        "checkpoint-port",
        ["1"; "checkpoint"; "."; "1"; "stream"; "connect"; "0"],
        usage))
    test(
      _TestStartup.with_args(
        program, "keyword", ["1"; "other"; "."; "1"; "stream"], usage))
    test(
      _TestStartup.with_args(
        program, "directory", ["1"; "checkpoint"; ""; "1"; "stream"], usage))
    test(
      _TestStartup.with_args(
        program, "stream", ["1"; "checkpoint"; "."; "1"; ""], usage))
    test(
      _TestStartup.with_args(
        program,
        "checkpoint-mode",
        ["1"; "checkpoint"; "."; "1"; "stream"; "other"; "1"],
        usage))
    for port in ["080"; "65536"; "http"].values() do
      test(_TestStartup.with_args(program, "port-" + port, [port], usage))
    end
    test(_TestStartup.with_args(program, "no-peer", ["1"; "listen"], usage))
    let short = "\x00\x00\x00\x01x"
    let bad = String.from_array([0; 0; 0; 9; 0; 0; 0; 0; 0; 0; 0; 1; 255])
    let second = String.from_array([0; 0; 0; 9; 0; 0; 0; 0; 0; 0; 0; 2; 'a'])
    test(
      _TestPassthrough(
        "detector/short", short, "", "input / decode failed"
        where program = program))
    test(
      _TestPassthrough(
        "detector/key", bad, "", "input / decode failed"
        where program = program))
    test(
      _TestPassthrough(
        "detector/gap", second, "", "stage 2 / TraceWindow / computation failed"
        where program = program))
    let a = String.from_array([0; 0; 0; 9; 0; 0; 0; 0; 0; 0; 0; 1; 'a'])
    let b = String.from_array([0; 0; 0; 9; 0; 0; 0; 0; 0; 0; 0; 1; 'b'])
    let input: String val =
      a + b + second + String.from_array(
        [ 0; 0; 0; 9; 0; 0; 0; 0; 0; 0; 0; 3; 'a'
          0; 0; 0; 9; 0; 0; 0; 0; 0; 0; 0; 4; 'a'
          0; 0; 0; 9; 0; 0; 0; 0; 0; 0; 0; 5; 'a' ])
    for paired in [false; true].values() do
      let suffix = if paired then "pair" else "local" end
      test(
        _TestPassthrough(
          "detector/history/" + suffix, input, _Histories, 6
          where program = program, paired = paired))
    end

  fun _replay(test: pt.PonyTest) =>
    let first =
      _Round.detector(
        0,
        4,
        [ _body('a', 1); _body('b', 1); _body('a', 2)
          _body('a', 3); _body('a', 4); _body('a', 5) ],
        [4; 6],
        _Histories)
    let more =
      _Round.detector(
        6,
        2,
        [_body('b', 2); _body('a', 6); _body('b', 3)],
        [8; 9],
        _RestoredRows)
    let empty = _Round.detector(9, 2, [], [], {(s: String): Bool => s == "" })
    test(_TestPair("detector", [first; more; empty]))

  fun _body(key: U8, number: U8): String =>
    String.from_array([0; 0; 0; 0; 0; 0; 0; number; key])

primitive \nodoc\ _RestoredRows
  fun apply(output: String): Bool =>
    _Histories.check(
      output,
      [("b", "0,0,1,2"); ("a", "3,4,5,6"); ("b", "0,1,2,3")])

primitive \nodoc\ _Histories
  fun apply(output: String): Bool =>
    let rows: Array[(String, String)] val =
      [ ("a", "0,0,0,1")
        ("b", "0,0,0,1")
        ("a", "0,0,1,2")
        ("a", "0,1,2,3")
        ("a", "1,2,3,4")
        ("a", "2,3,4,5") ]
    check(output, rows)

  fun check(output: String, rows: Array[(String, String)] val): Bool =>
    try
      var pos: USize = 0
      for (key, history) in rows.values() do
        let raw = output.array().read_u32(pos)?
        let size = ifdef littleendian then raw.bswap() else raw end
        pos = pos + 4
        if size.usize() > (output.size() - pos) then return false end
        let row = output.trim(pos, pos + size.usize())
        let prefix: String val =
          "{\"key\": \"" + key + "\", \"value\": [" + history +
            "], \"trace\": \".TraceID-1.TraceWindow-1\", \"ts\": \""
        let stamp = row.trim(prefix.size(), row.size() - 2).u64()?
        if row != (prefix + stamp.string() + "\"}") then return false end
        pos = pos + size.usize()
      end
      pos == output.size()
    else
      false
    end

class \nodoc\ iso _TestDetector is pt.UnitTest
  fun name(): String => "detector/sequence"

  fun apply(h: pt.TestHelper) ? =>
    let bytes: Array[U8] val = [128; 1; 2; 3; 4; 5; 6; 7; 'a'; 0; 'b']
    let high = detector.Readings.decode(bytes)?
    h.assert_eq[U64](0x8001_0203_0405_0607, high.number)
    h.assert_eq[String]("a\x00b", high.key)
    h.assert_array_eq[U8](
      bytes, _WireBytes(detector.Readings.encode(high, buffered.Writer)))
    h.assert_false(high.key.cpointer().eq(bytes.trim(8).cpointer()))
    let tagged = detector.TaggedReadings.decode(bytes)?
    h.assert_eq[String](high.key, detector.ByKey(tagged))
    h.assert_eq[U64](high.number, tagged.reading.number)
    h.assert_array_eq[U8](
      bytes,
      _WireBytes(detector.TaggedReadings.encode(tagged, buffered.Writer)))
    let full: Array[U8] val = recover Array[U8].init('x', 264) end
    let long: Array[U8] val = recover Array[U8].init('x', 265) end
    h.assert_eq[USize](256, detector.Readings.decode(full)?.key.size())
    h.assert_error({()? => detector.Readings.decode(long)? })
    h.assert_error({()? => detector.Readings.decode(bytes.trim(0, 8))? })

    h.assert_error({()? => detector.Reading(1, "")? })
    h.assert_error({()? => detector.Reading(1, String.from_array(long))? })
    let truncated = String.from_array([97; 240; 159])
    h.assert_error({()? => detector.Reading(1, truncated)? })
    let unicode = "�🦉"
    h.assert_eq[String](unicode, detector.Reading(1, unicode)?.key)

    let state = detector.TraceWindow.initial_state()
    _reject(h, state, 2)?
    let history: Array[String] val =
      ["0,0,0,1"; "0,0,1,2"; "0,1,2,3"; "1,2,3,4"; "2,3,4,5"]
    for (i, numbers) in history.pairs() do
      let item = detector.Reading(i.u64() + 1, "a\"b")?
      let results = detector.TraceID(item)
      let input = results.next()?
      h.assert_false(results.has_next())
      h.assert_eq[String](item.key, detector.ByKey(input))
      let before = time.Time.nanos()
      let body = detector.TraceWindow(input, state)?
      let after = time.Time.nanos()
      let start: String val =
        "{\"key\": \"a\\\"b\", \"value\": [" + numbers +
          "], \"trace\": \".TraceID-1.TraceWindow-1\", \"ts\": \""
      let stamp = body.trim(start.size(), body.size() - 2).u64()?
      h.assert_true((before <= stamp) and (stamp <= after))
      h.assert_eq[String](start + stamp.string() + "\"}", body)
      let packet = _WireBytes(detector.Frames(body, buffered.Writer))
      h.assert_eq[String](body, String.from_array(packet.trim(4)))
      h.assert_array_eq[U8]([0; 0; 0; body.size().u8()], packet.trim(0, 4))
    end
    h.assert_eq[String]("a\"b", state.key)
    _reject(h, state, 4)?
    _reject(h, state, 5)?
    _reject(h, state, 7)?
    _reject(h, state, 6, "wrong")?
    let max = U64.max_value()
    state.oldest = max - 4
    state.second = max - 3
    state.third = max - 2
    state.latest = max - 1
    let last = detector.Tagged(detector.Reading(max, state.key)?)
    let max_body = detector.TraceWindow(last, state)?
    h.assert_eq[U64](max, state.latest)
    h.assert_true(max_body.contains(
      "[18446744073709551612,18446744073709551613," +
        "18446744073709551614,18446744073709551615]"))
    _reject(h, state, 0)?

  fun _reject(
    h: pt.TestHelper,
    state: detector.History,
    number: U64,
    key: String = "a\"b")
    ?
  =>
    let input = detector.Tagged(detector.Reading(number, key)?)
    let original = state.key
    let oldest = state.oldest
    let second = state.second
    let third = state.third
    let latest = state.latest
    try
      detector.TraceWindow(input, state)?
      h.fail("accepted " + number.string())
    end
    h.assert_eq[String](original, state.key)
    h.assert_eq[U64](oldest, state.oldest)
    h.assert_eq[U64](second, state.second)
    h.assert_eq[U64](third, state.third)
    h.assert_eq[U64](latest, state.latest)

class \nodoc\ iso _TestHistoryCodec is pt.UnitTest
  fun name(): String => "detector/checkpoint"

  fun apply(h: pt.TestHelper) ? =>
    let max = U64.max_value()
    _roundtrip(h, 0, 0, 0, 0)?
    _roundtrip(h, 0, 0, 1, 2)?
    _roundtrip(h, 7, 8, 9, 10)?
    _roundtrip(h, max - 3, max - 2, max - 1, max)?
    let raw: Array[U8] val = recover Array[U8].init(0, 33) end
    let long: Array[U8] val = recover Array[U8].init(97, 257) end
    let full = String.from_array(long.trim(0, 256))
    _roundtrip(h, 0, 0, 0, 1, full)?
    _roundtrip(h, 0, 1, 2, 3, "π🦉")?
    let invalid: Array[Array[U8] val] val =
      [ raw.trim(0, 31)
        raw
        _bytes(0, 0, 0, 1).trim(0, 32)
        _bytes(0, 0, 0, 1, String.from_array([240; 159]))
        _bytes(0, 0, 0, 1, String.from_array(long))
        _bytes(0, 0, 7, 8)
        _bytes(1, 2, 0, 1)
        _bytes(7, 7, 8, 9)
        _bytes(7, 8, 9, 11)
        _bytes(max, 0, 1, 2) ]
    for data in invalid.values() do
      h.assert_error({()? => detector.Histories.decode(data)? })
    end

    let state = detector.Histories.decode(_bytes(0, 0, 1, 2))?
    let wrong = detector.Tagged(detector.Reading(3, "b")?)
    try
      detector.TraceWindow(wrong, state)?
      h.fail("accepted the wrong key after restore")
    end
    detector.TraceWindow(detector.Tagged(detector.Reading(3, "a")?), state)?
    h.assert_eq[U64](3, state.latest)

  fun _bytes(a: U64, b: U64, c: U64, d: U64, key: String = "a")
    : Array[U8] val
  =>
    let writer = buffered.Writer
    writer .> u64_be(a) .> u64_be(b) .> u64_be(c) .> u64_be(d)
    if d != 0 then writer.write(key) end
    _WireBytes(writer.done())

  fun _roundtrip(
    h: pt.TestHelper,
    a: U64,
    b: U64,
    c: U64,
    d: U64,
    key: String = "a")
    ?
  =>
    let bytes = _bytes(a, b, c, d, key)
    let state = detector.Histories.decode(bytes)?
    h.assert_eq[U64](a, state.oldest)
    h.assert_eq[U64](b, state.second)
    h.assert_eq[U64](c, state.third)
    h.assert_eq[U64](d, state.latest)
    h.assert_eq[String](if d == 0 then "" else key end, state.key)
    let result = detector.Histories.encode(state, buffered.Writer)
    h.assert_array_eq[U8](bytes, _WireBytes(result))
    h.assert_true(state isnt detector.Histories.decode(bytes)?)
