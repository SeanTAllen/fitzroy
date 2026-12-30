use pt = "pony_test"

class \nodoc\ iso _TestReceiverReceipts is pt.UnitTest
  fun name(): String => "ledger/wire/receipts"

  fun apply(h: pt.TestHelper) ? =>
    let b = _SegmentFixture.binding()?
    let wire = _ReceiverWire(b, 5)?
    let f = _LedgerFixture
    let max = U64.max_value()
    let z = f.bytes(0)
    let d = f.bytes(3)
    let excess = (max / 28) + 1
    let head = f.first(b, 2)
    _successor(h, wire, None, f.second(b, 3))
    for invalid in
      [ f.first(b, 0); f.first(b, 5); f.first(b, 6)
        _LedgerReceipt(b, 1, 0, 0, z, 10, 2, d)
        _LedgerReceipt(b, 1, 1, 1, z, 10, 2, d)
        _LedgerReceipt(b, 1, 1, 0, d, 10, 2, d)
        _LedgerReceipt(b, 1, 1, 0, z, 0, 0, d)
        f.second(b, 3 where base = max, pos = max)
        f.second(b, 3 where pos = 9)
        f.second(b, 3 where cp = 12)
        f.second(b, 3 where count = excess)
        f.second(b, 3 where previous = f.bytes(3, 31))
        f.second(b, 3 where previous = f.bytes(3, 33))
        f.second(b, 3 where digest = f.bytes(4, 31))
        f.second(b, 3 where digest = f.bytes(4, 33))
        f.second(b, 5); f.second(b, 6) ].values()
    do
      _invalid(h, wire, invalid)
      _successor(h, wire, head, invalid)
    end
    for broken in
      [ f.second(b, 1)
        f.second(b, 3 where cp = 3)
        f.second(b, 3 where base = 11)
        f.second(b, 3 where previous = f.bytes(5)) ].values()
    do
      h.assert_true(broken.valid())
      _successor(h, wire, head, broken)
    end
    let last = _LedgerReceipt(b, 2, max, max - 1, d, max, 0, z)
    h.assert_true(last.valid())
    _successor(h, wire, last, f.first(b, 3))
    let nil': _Bytes = [0xc0]
    let current = f.first(b, 5)
    let body = _WideRecovery.report(5, nil', 1, _WideRecovery.receipt(current))
    h.assert_error({()? => wire.reply(body)? })
    _reject(h, wire, None, _LedgerPrepared(current))
    let first = _GreetingFixture.first()
    let bad = _Join([[as U8: 0x96]; first.trim(1)])
    _fields(h, wire, bad)
    let signed = _Join([[as U8: 0x97; 0xd0; 2]; first.trim(2)])
    _fields(h, wire, signed)

  fun _invalid(h: pt.TestHelper, wire: _ReceiverWire, r: _LedgerReceipt) =>
    let proof = _WorkerDecision.checkpoint(wire.binding, 5, r)
    h.assert_error({()? => wire.resolve(proof)? })
    _reject(h, wire, r, None)
    _fields(h, wire, _WideRecovery.receipt(r))

  fun _fields(h: pt.TestHelper, wire: _ReceiverWire, raw: _Bytes) =>
    let decision = _Join([[as U8: 0x94; 1; 35; 5]; raw])
    let ready = _Join([[as U8: 0x94; 1; 36; 5]; raw])
    let state = _WideRecovery.report(5, raw, 0, [0xc0])
    h.assert_error({()? => wire.decision(decision)? })
    h.assert_error({()? => wire.reply(ready)? })
    h.assert_error({()? => wire.reply(state)? })

  fun _successor(
    h: pt.TestHelper,
    wire: _ReceiverWire,
    head: (_LedgerReceipt | None),
    next: _LedgerReceipt)
  =>
    _reject(h, wire, head, _LedgerPrepared(next))
    _reject(h, wire, head, _LedgerAborted(next))
    let w = _WideRecovery
    let prior: _Bytes =
      match \exhaustive\ head
      | None => [0xc0]
      | let r: _LedgerReceipt => w.receipt(r)
      end
    for kind in [as U64: 1; 2].values() do
      let body = w.report(5, prior, kind, w.receipt(next))
      h.assert_error({()? => wire.reply(body)? })
    end

  fun _reject(
    h: pt.TestHelper,
    wire: _ReceiverWire,
    head: (_LedgerReceipt | None),
    next: _LedgerNext)
  =>
    let s = _LedgerState._create(wire.binding, 5, head, next)
    h.assert_error({()? => wire.state(s, 0)? })
    h.assert_error({()? => wire.ready(s)? })
