use pt = "pony_test"
use time = "time"

class \nodoc\ iso _TestCustomFrames is pt.UnitTest
  fun name(): String => "tcp/custom-frames"

  fun apply(h: pt.TestHelper) ? =>
    _bounds(h)?
    let stream = "F\x02abF\x00F\x01c"
    let framing = _config(_Marker)._framing()?
    _CheckChunks(h, stream, 0, framing)
    _CheckChunks(h, stream, U16.max_value(), framing)
    h.for_all[U16](recover pt.Generators.u16() end)(
      {(mask, check) => _CheckChunks(check, stream, mask, framing) })?

    let split = _Frames(2, framing)
    split.append("F")
    h.assert_true(split.next() is None)
    h.assert_false(split.empty())
    split.append("\x02")
    h.assert_true(split.next() is None)
    h.assert_false(split.empty())
    split.append("x")
    h.assert_true(split.next() is None)
    h.assert_false(split.empty())
    split.append("y")
    _body(h, split, "xy")
    h.assert_true(split.empty())

    let invalid = _Frames(2, framing)
    invalid.append("!\x00")
    h.assert_true(invalid.next() is _InvalidHeader)
    let max = _config(_Fixed(1, USize.max_value()))
    let huge = _Frames(1_048_576, max._framing()?)
    huge.append("x")
    h.assert_true(huge.next() is _Oversized)

  fun _bounds(h: pt.TestHelper) ? =>
    let zero = _config(_Fixed(0, 0))
    let excess = _config(_Fixed(1_048_577, 0))
    h.assert_error({()? => zero._framing()? })
    h.assert_error({()? => excess._framing()? })
    let one = _Frames(1, _config(_Fixed(1, 1))._framing()?)
    one.append("xa")
    _body(h, one, "a")
    let limit: USize = 1_048_576
    let large = _Frames(limit, _config(_Fixed(limit, limit))._framing()?)
    large.append("h".repeat_str(limit - 1))
    h.assert_true(large.next() is None)
    large.append("h")
    h.assert_true(large.next() is None)
    h.assert_false(large.empty())
    let body: String val = "b".repeat_str(limit)
    large.append(body)
    _body(h, large, body)
    h.assert_true(large.empty())

  fun _body(h: pt.TestHelper, frames: _Frames, expected: String) =>
    match frames.next()
    | let data: Array[U8] val =>
      h.assert_eq[String](expected, String.from_array(data))
    else h.fail("missing body")
    end

  fun _config(handler: FramedSourceHandler[String]): TCPSourceConfig[String] =>
    TCPSourceConfig[String].framed(handler, "127.0.0.1", 0)

primitive \nodoc\ _Marker
  fun header_length(): USize => 2

  fun payload_length(header: Array[U8] iso): USize ? =>
    if (header.size() != 2) or (header(0)? != 'F') then error end
    let size = header(1)?.usize()
    // Changing the isolated header must leave the body and next frame intact.
    header.push(255)
    size

  fun decode(body: Array[U8] val): String => String.from_array(body)

class \nodoc\ val _Fixed
  let _header: USize
  let _body: USize

  new val create(header: USize, body: USize) =>
    _header = header
    _body = body

  fun header_length(): USize => _header

  fun payload_length(header: Array[U8] iso): USize ? =>
    if header.size() != _header then error end
    _body

  fun decode(body: Array[U8] val): String => String.from_array(body)

class \nodoc\ iso _TestHeaderCalls is pt.UnitTest
  fun name(): String => "tcp/header-calls"

  fun apply(h: pt.TestHelper) ? =>
    h.long_test(time.Nanos.from_seconds(5))
    let calls = _FrameCalls(h)
    let input = TCPSourceConfig[U8].framed(_CountingHeader(calls), "::1", 0)
    let frames = _Frames(2, input._framing()?)
    frames.append("\x02")
    h.assert_true(frames.next() is None)
    frames.append("a")
    h.assert_true(frames.next() is None)
    frames.append("b\x00")
    h.assert_true(frames.next() isnt None)
    h.assert_true(frames.next() isnt None)
    h.assert_true(frames.next() is None)
    h.assert_true(frames.empty())
    calls.check()

class \nodoc\ val _CountingHeader
  let _calls: _FrameCalls

  new val create(calls: _FrameCalls) => _calls = calls

  fun header_length(): USize =>
    _calls.size_query()
    1

  fun payload_length(header: Array[U8] iso): USize ? =>
    let size = header(0)?
    _calls.length_query(size)
    size.usize()

  fun decode(body: Array[U8] val): U8 => body.size().u8()

actor \nodoc\ _FrameCalls
  let _h: pt.TestHelper
  var _sizes: USize = 0
  embed _lengths: Array[U8] = Array[U8]

  new create(h: pt.TestHelper) => _h = h

  be size_query() => _sizes = _sizes + 1
  be length_query(size: U8) => _lengths.push(size)

  be check() =>
    _h.assert_eq[USize](1, _sizes)
    _h.assert_array_eq[U8]([2; 0], _lengths)
    _h.complete(true)
