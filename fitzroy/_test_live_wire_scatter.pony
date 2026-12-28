use pt = "pony_test"

class \nodoc\ iso _TestLiveScatter is pt.UnitTest
  fun name(): String => "ledger/wire/live/scatter"

  fun apply(h: pt.TestHelper) ? =>
    let b = _SegmentFixture.binding()?
    let max = U64.max_value()
    let key = _LedgerRequest(b, max, max)
    let wire = _LiveWire(_ReceiverWire(b, max)?)
    _LiveScatter(h, wire, key, 1, 1, 1, [])?
    let zeros = recover val Array[ByteSeq].init("", 64) end
    _LiveScatter(h, wire, key, 1, 1, 1, zeros)?
    let excess = recover val Array[ByteSeq].init("", 65) end
    h.assert_error({()? => wire.data(key, 1, 1, 1, excess)? })
    let block = _LedgerFixture.bytes(10, 16_384)
    let full =
      recover val
        let a = Array[ByteSeq](64)
        var i: USize = 0
        while i < 32 do
          a.push(block)
          a.push(String.from_array(block))
          i = i + 1
        end
        a
      end
    _LiveScatter(h, wire, key, max, max, max, full)?
    let extra = recover val full.clone() .> push("") end
    h.assert_error({()? => wire.data(key, 1, 1, 1, extra)? })
    let large = _LedgerFixture.bytes(1, 1_048_576)
    let big: Array[ByteSeq] val = [large.trim(0, 1); large]
    h.assert_error({()? => wire.data(key, 1, 1, 1, big)? })
    let bytes: _Bytes = [0; 255; 0; 255]
    let overlapping: Array[ByteSeq] val =
      [bytes.trim(0, 3); bytes.trim(1); bytes.clone(); bytes; bytes]
    _LiveScatter(h, wire, key, 1, 2, 3, overlapping)?

    let gen =
      recover val
        let width =
          pt.Generators.one_of[U64](
            [1; 127; 128; 255; 256; 65_535; 65_536; 0x1_0000_0000; max])
        let size =
          pt.Generators.one_of[USize]([0; 1; 2; 255; 256; 65_535; 65_536])
        let split = pt.Generators.u64(0, 65_536)
        let cuts = pt.Generators.zip2[USize, U64](size, split)
        pt.Generators.zip4[U64, U64, U64, _ScatterSplit](
          width, width, width, cuts.map[_ScatterSplit]({(p) =>
            _ScatterSplit(p._1, p._2.usize())}))
      end

    h.for_all[(U64, U64, U64, _ScatterSplit)](gen)(
      {(sample, h')(wire, key) =>
        (let seq, let frame, let ordinal, let split) = sample
        let cut = split.cut
        let size = split.size
        let a = _LedgerFixture.bytes(0, cut)
        let b' = _LedgerFixture.bytes(255, size - cut)
        let chunks: Array[ByteSeq] val = [""; a; ""; String.from_array(b'); ""]
        try
          _LiveScatter(h', wire, key, seq, frame, ordinal, chunks)?
        else h'.fail("record exchange failed")
        end
      })?

class \nodoc\ val _ScatterSplit is Stringable
  let size: USize
  let cut: USize

  new val create(size': USize, offset: USize) =>
    size = size'
    cut = offset % (size + 1)

  fun string(): String iso^ =>
    recover iso
      String
        .> append(cut.string())
        .> append(" of ")
        .> append(size.string())
    end

primitive \nodoc\ _LiveScatter
  fun apply(
    h: _SnapCheck,
    wire: _LiveWire,
    key: _LedgerRequest,
    seq: U64,
    frame: U64,
    ordinal: U64,
    chunks: Array[ByteSeq] val)
    ?
  =>
    let packet = wire.data(key, seq, frame, ordinal, chunks)?
    let frames = _Frames(_ReceiverProtocol.request_live())
    _CheckScatter(h, chunks, packet)?
    for part in packet.values() do frames.append(part) end
    let d = wire.request(frames.next() as _Bytes)? as _ReceiverData
    h.assert_true(frames.empty())
    _LiveFixture.key(h, key, d.request)
    h.assert_eq[U64](seq, d.sequence)
    h.assert_eq[U64](frame, d.frame)
    h.assert_eq[U64](ordinal, d.ordinal)
    h.assert_array_eq[U8](_Join(chunks), d.body)
    let credit = _Join(wire.credit(d.request, d.sequence)?)
    let c = wire.reply(credit.trim(4))? as _ReceiverCredit
    _LiveFixture.key(h, key, c.request)
    h.assert_eq[U64](seq, c.sequence)

primitive \nodoc\ _CheckScatter
  fun apply(h: _SnapCheck, parts: Array[ByteSeq] val, wire: Array[ByteSeq] val)
    ?
  =>
    for part in wire.values() do h.assert_true(part.size() > 0) end
    var i = parts.size()
    var j = wire.size()
    while i > 0 do
      i = i - 1
      let chunk = parts(i)?
      if chunk.size() > 0 then
        j = j -? 1
        h.assert_true(chunk is wire(j)?)
      end
    end
