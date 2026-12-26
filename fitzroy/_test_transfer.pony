use pt = "pony_test"

class \nodoc\ iso _TestTransfer is pt.UnitTest
  fun name(): String => "workers/transfer"

  fun apply(h: pt.TestHelper) ? =>
    let out: _Transfer = _Transfer
    let x: _Bytes = ['x']
    let y: _Bytes = ['y']
    let packet = out([x; y], 3) as Array[ByteSeq] val
    h.assert_true(packet(packet.size() - 2)? is x)
    h.assert_true(packet(packet.size() - 1)? is y)
    let wire = _Join(packet)
    let fixture: _Bytes =
      [0; 0; 0; 13; 0x96; 1; 1; 1; 3; 0xc0; 0xc6; 0; 0; 0; 2; 'x'; 'y']
    h.assert_array_eq[U8](fixture, wire)
    let first = _Record(fixture.trim(4), 1, 0, false)?
    h.assert_eq[String]("xy", String.from_array(first.body))
    h.assert_eq[U64](3, first.frame)
    h.assert_true(first.key is None)
    let second = out([], 3, "") as Array[ByteSeq] val
    let raw = _Join(second)
    let empty: _Bytes =
      [0; 0; 0; 12; 0x96; 1; 1; 2; 3; 0xc4; 0; 0xc6; 0; 0; 0; 0]
    h.assert_array_eq[U8](empty, raw)
    let with_key = _Record(raw.trim(4), 2, 3, true)?
    h.assert_eq[String]("", with_key.key as String)
    h.assert_eq[USize](0, with_key.body.size())
    let no_bytes = recover val Array[ByteSeq].init("", 64) end
    let fresh: _Transfer = _Transfer
    let blank = fresh(no_bytes, 3) as Array[ByteSeq] val
    for piece in blank.values() do h.assert_true(piece.size() > 0) end
    let none = _Record(_Join(blank).trim(4), 1, 0, false)?
    h.assert_eq[USize](0, none.body.size())
    let max = U64.max_value()
    let high: _Bytes =
      [ 0x96; 1; 1; 0xcf; 255; 255; 255; 255; 255; 255; 255; 255
        0xcf; 255; 255; 255; 255; 255; 255; 255; 255; 0xc0; 0xc4; 0 ]
    h.assert_eq[U64](max, _Record(high, max, max, false)?.frame)

    let exact: String val = "a".repeat_str(_Limits.bytes())
    let part: String val = "b".repeat_str(16_384)
    let many: Array[ByteSeq] val = recover val Array[ByteSeq].init(part, 64) end
    let chunks = out(many, max, exact) as Array[ByteSeq] val
    var i: USize = 0
    while i < 64 do
      h.assert_true(chunks((chunks.size() - 1) - i)? is part)
      i = i + 1
    end
    let framed = _Frames(_Wire.limit())
    for chunk in chunks.values() do framed.append(chunk) end
    let body = framed.next() as _Bytes
    let record = _Record(body, 3, 3, true)?
    h.assert_eq[String](exact, record.key as String)
    h.assert_eq[USize](_Limits.bytes(), record.body.size())
    h.assert_eq[U8]('b', record.body(0)?)
    h.assert_eq[U8]('b', record.body(_Limits.bytes() - 1)?)
    h.assert_true(framed.empty())

    // array32, four uint64 fields and two bin32 fields.
    let array: _Bytes = [0xdd; 0; 0; 0; 6]
    let one: _Bytes = [0xcf; 0; 0; 0; 0; 0; 0; 0; 1]
    let binary: _Bytes = [0xc6; 0; 16; 0; 0]
    let widest =
      _Join([array; one; one; one; one; binary; exact; binary; exact])
    h.assert_eq[USize](_Wire.limit(), widest.size())
    let job = _CodecApp[String]("a")._job("A", "1") as _Job
    h.assert_true(_Signals.decode(widest, job)? is _Data)
    let full = _Frames(_Wire.limit())
    full.append([0; 32; 0; 51])
    full.append(widest)
    let accepted = _Record(full.next() as _Bytes, 1, 0, true)?
    h.assert_eq[String](exact, accepted.key as String)
    h.assert_eq[String](exact, String.from_array(accepted.body))
    full.append([0; 32; 0; 52])
    h.assert_true(full.next() is _Oversized)

    let extra: Array[ByteSeq] val = recover val Array[ByteSeq].init("", 65) end
    h.assert_eq[String]("peer / too many buffers", out(extra, 4) as String)
    h.assert_eq[String](
      "peer / record too large", out([exact; "b"], 4) as String)
    h.assert_eq[String](
      "peer / key too large", out([], 5, exact + "b") as String)

primitive \nodoc\ _Join
  fun apply(chunks: Array[ByteSeq] val): _Bytes =>
    let combined: String val =
      recover val
        let bytes = String
        for chunk in chunks.values() do bytes.append(chunk) end
        bytes
      end
    combined.array()

class \nodoc\ iso _TestBadTransfer is pt.UnitTest
  fun name(): String => "workers/malformed"

  fun apply(h: pt.TestHelper) ? =>
    let valid: _Bytes = [0x96; 1; 1; 1; 1; 0xc0; 0xc4; 1; 255]
    let record = _Record(valid, 1, 0, false)?
    h.assert_array_eq[U8]([255], record.body)
    for i in valid.keys() do
      _reject(h, valid.trim(0, i))
    end
    _reject(h, valid where keyed = true)
    _reject(h, [0x96; 1; 1; 0xd0; 1; 1; 0xc0; 0xc4; 0])
    _reject(h, valid where previous = 2)
    _reject(h, valid where expected = 2)
    _reject(h, [0x95; 1; 1; 1; 1; 0xc0; 0xc4; 0])
    _reject(h, [0x96; 2; 1; 1; 1; 0xc0; 0xc4; 0])
    _reject(h, [0x96; 1; 2; 1; 1; 0xc0; 0xc4; 0])
    _reject(h, [0x96; 1; 1; 0; 1; 0xc0; 0xc4; 0] where expected = 0)
    _reject(h, [0x96; 1; 1; 1; 0; 0xc0; 0xc4; 0])
    _reject(h, [0x96; 1; 1; 1; 1; 0xc4; 0; 0xc4; 0])
    _reject(h, [0x96; 1; 1; 1; 1; 0xc0; 0xa0])
    _reject(h, [0x96; 1; 1; 1; 1; 0xc0; 0xc4; 0; 0])
    let over: String val = "x".repeat_str(_Limits.bytes() + 1)
    let start: _Bytes = [0x96; 1; 1; 1; 1; 0xc0; 0xc6; 0; 16; 0; 1]
    _reject(h, _Join([start; over]))
    let keyed: _Bytes = [0x96; 1; 1; 1; 1; 0xc6; 0; 16; 0; 1]
    let empty: _Bytes = [0xc4; 0]
    _reject(h, _Join([keyed; over; empty]) where keyed = true)

  fun _reject(
    h: pt.TestHelper,
    data: _Bytes,
    expected: U64 = 1,
    previous: U64 = 0,
    keyed: Bool = false)
  =>
    try
      _Record(data, expected, previous, keyed)?
      h.fail("accepted malformed transfer")
    end
