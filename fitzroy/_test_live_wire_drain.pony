use pt = "pony_test"

class \nodoc\ iso _TestLiveWireDrain is pt.UnitTest
  fun name(): String => "ledger/wire/live/drain"

  fun apply(h: pt.TestHelper) ? =>
    let b = _SegmentFixture.binding()?
    let wire = _LiveWire(_ReceiverWire(b, 5)?)
    let f = _LedgerFixture
    let head = f.first(b, 2)
    let next = f.second(b, 3)
    _check(h, wire, b, 5, None, None)?
    _check(h, wire, b, 5, None, _LedgerAborted(head))?
    _check(h, wire, b, 5, head, _LedgerAborted(next))?
    _check(h, wire, b, 5, f.second(b, 5), None)?
    _check(h, wire, b, 5, f.copy(head)?, None)?
    let max = U64.max_value()
    let last = _LiveWire(_ReceiverWire(b, max)?)
    let end' = f.second(b, max - 1, max, max - 1 where pos = max)
    _check(h, last, b, max, end', None)?

    let other = f.owner()?
    _reject(h, wire, _LedgerState._create(other, 5, None, None))
    _reject(h, wire, _LedgerState._create(b, 4, None, None))
    _reject(h, wire, _LedgerState._create(b, 5, f.first(other), None))
    for bad in [f.second(b, 6); f.second(b, 5 where pos = 10)].values() do
      _reject(h, wire, _LedgerState._create(b, 5, bad, None))
      for kind in [as U8: 44; 45; 46].values() do
        let raw = _WideRecovery.receipt(bad)
        let body = _Join([[as U8: 0x94; 1; kind; 5]; raw])
        h.assert_error({()? => wire.request(body)? })
        h.assert_error({()? => wire.reply(body)? })
      end
    end
    for n in
      [ _LedgerPrepared(next)
        _LedgerPrepared(f.second(b, 5))
        _LedgerAborted(f.second(b, 5))
        _LedgerAborted(f.second(other, 3))
        _LedgerAborted(f.second(b, 3 where base = 11)) ].values()
    do
      _reject(h, wire, _LedgerState._create(b, 5, head, n))
    end

  fun _reject(h: pt.TestHelper, wire: _LiveWire, state: _LedgerState) =>
    h.assert_error({()? => wire.finish(state)? })
    h.assert_error({()? => wire.drained(state)? })
    h.assert_error({()? => wire.confirm(state)? })

  fun _check(
    h: pt.TestHelper,
    wire: _LiveWire,
    b: _LedgerBinding,
    session: U64,
    head: (_LedgerReceipt | None),
    next: _LedgerNext)
    ?
  =>
    let s = _RestoreLedger(b, session, head, next) as _LedgerState
    let a = _Join(wire.finish(s)?)
    let d = _Join(wire.drained(s)?)
    let c = _Join(wire.confirm(s)?)
    if head is None then
      h.assert_array_eq[U8]([0; 0; 0; 5; 0x94; 1; 44; 5; 0xc0], a)
      h.assert_array_eq[U8]([0; 0; 0; 5; 0x94; 1; 45; 5; 0xc0], d)
      h.assert_array_eq[U8]([0; 0; 0; 5; 0x94; 1; 46; 5; 0xc0], c)
    end
    let ending = wire.request(a.trim(4))? as _ReceiverEnd
    let drained = wire.reply(d.trim(4))? as _ReceiverDrained
    let confirm = wire.request(c.trim(4))? as _ReceiverConfirm
    for got in [ending.head; drained.head; confirm.head].values() do
      match \exhaustive\ head
      | None => h.assert_true(got is None)
      | let r: _LedgerReceipt =>
        let actual = got as _LedgerReceipt
        h.assert_true(actual.binding is b)
        _LedgerFixture.check(h, r, actual)
      end
    end
