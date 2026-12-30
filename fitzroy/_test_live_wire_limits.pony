use buffered = "buffered"
use pt = "pony_test"

class \nodoc\ iso _TestLiveWireLimits is pt.UnitTest
  fun name(): String => "ledger/wire/live/limits"

  fun apply(h: pt.TestHelper) ? =>
    let max = U64.max_value()
    let b = _SegmentFixture.binding()?
    let wire = _LiveWire(_ReceiverWire(b, max)?)
    let key = _LedgerRequest(b, max, max)
    let f = _LedgerFixture
    let w = _WideRecovery
    let payload = f.bytes(255, 1_048_576)
    let data = w.header(8, 38, max)
    for value in [max; max; max; max].values() do w.uint(data, value) end
    w.bin(data, payload)
    let raw = _Join(data.done())
    let limit = _ReceiverProtocol.request_live()
    h.assert_eq[USize](1_048_649, limit)
    _frame(h, limit, raw)?
    let d = wire.request(raw)? as _ReceiverData
    _LiveFixture.key(h, key, d.request)
    h.assert_eq[U64](max, d.sequence)
    h.assert_eq[U64](max, d.frame)
    h.assert_eq[U64](max, d.ordinal)
    h.assert_array_eq[U8](payload, d.body)
    let credit = _Join(wire.credit(key, max)?)
    let c = wire.reply(credit.trim(4))? as _ReceiverCredit
    _LiveFixture.key(h, key, c.request)
    h.assert_eq[U64](max, c.sequence)

    let last = f.second(b, max, max, max - 1 where pos = max, count = max / 28)
    let out = w.header(5, 43, max)
    w.uint(out, max)
    out.write(w.receipt(last))
    let proof = _Join(out.done())
    let cap = _ReceiverProtocol.reply_live()
    h.assert_eq[USize](165, cap)
    _frame(h, cap, proof)?
    let ack = wire.reply(proof)? as _ReceiverCommitted
    _LiveFixture.key(h, key, ack.request)
    f.check(h, last, ack.receipt)
    let drain = w.header(4, 45, max)
    drain.write(w.receipt(last))
    let end' = _Join(drain.done())
    h.assert_eq[USize](156, end'.size())
    let done = wire.reply(end')? as _ReceiverDrained
    f.check(h, last, done.head as _LedgerReceipt)
    let extra = _Join([end'; "x"])
    h.assert_error({()? => wire.reply(extra)? })
    _bins(h, b)?

  fun _frame(h: pt.TestHelper, limit: USize, raw: _Bytes) ? =>
    h.assert_eq[USize](limit, raw.size())
    let header: buffered.Writer = buffered.Writer
    header.u32_be(limit.u32())
    let frames = _Frames(limit)
    frames.append(_Join(header.done()))
    frames.append(raw)
    h.assert_array_eq[U8](raw, frames.next() as _Bytes)
    h.assert_true(frames.empty())
    header.u32_be(limit.u32() + 1)
    frames.append(_Join(header.done()))
    h.assert_true(frames.next() is _Oversized)

  fun _bins(h: pt.TestHelper, b: _LedgerBinding) ? =>
    let wire = _LiveWire(_ReceiverWire(b, 3)?)
    let key = _LedgerRequest(b, 3, 2)
    h.assert_error({()? => wire.credit(key, 0)? })
    h.assert_error({()? => wire.data(key, 0, 1, 1, [])? })
    let first = _LedgerRequest(b, 3, 1)
    h.assert_error({()? => wire.data(first, 1, 0, 1, [])? })
    h.assert_error({()? => wire.data(key, 1, 1, 0, [])? })
    let header: _Bytes = [0xdc; 0; 8; 1; 38; 3; 2; 4; 6; 7]
    for n in [as U8: 0; 3].values() do
      let data = _LedgerFixture.bytes(255, n.usize())
      for prefix in
        [as _Bytes: [0xc4; n]; [0xc5; 0; n]; [0xc6; 0; 0; 0; n]].values()
      do
        let raw = _Join([header; prefix; data])
        let d = wire.request(raw)? as _ReceiverData
        h.assert_array_eq[U8](data, d.body)
      end
    end
    let large = _LedgerFixture.bytes(1, 1_048_577)
    let start: _Bytes = [0xc6; 0; 16; 0; 1]
    let over = _Join([header; start; large])
    h.assert_true(over.size() < _ReceiverProtocol.request_live())
    h.assert_error({()? => wire.request(over)? })
