use pt = "pony_test"

class \nodoc\ iso _TestReceiverGrammar is pt.UnitTest
  fun name(): String => "ledger/wire/grammar"

  fun apply(h: pt.TestHelper) ? =>
    let f = _GreetingFixture
    let wire = _ReceiverWire(_SegmentFixture.binding()?, 5)?
    for frame in f.frames().values() do
      let body = frame.trim(4)
      let kind = body(2)?
      if kind != 32 then h.assert_error({()? => _ReceiverWire.open(body)? }) end
      if (kind != 34) and (kind != 35) then
        h.assert_error({()? => wire.decision(body)? })
      end
      if (kind != 33) and (kind != 36) and (kind != 37) then
        h.assert_error({()? => wire.reply(body)? })
      end
      var i: USize = 0
      while i < body.size() do
        _invalid(h, wire, body.trim(0, i))
        i = i + 1
      end
      _invalid(h, wire, _Join([body; [as U8: 0xc0]]))
      _invalid(h, wire, _Join([[as U8: body(0)? + 1]; body.trim(1)]))
      _invalid(h, wire, _Join([body.trim(0, 1); "\x02"; body.trim(2)]))
      let signed: _Bytes = [0xd0; 1]
      _invalid(h, wire, _Join([body.trim(0, 1); signed; body.trim(2)]))
      _invalid(h, wire, _Join([body.trim(0, 2); "\x7f"; body.trim(3)]))
      _invalid(h, wire, _Join([body.trim(0, 3); "\x00"; body.trim(4)]))
      if kind != 32 then
        for session in [as U8: 4; 6].values() do
          let raw = _Join([body.trim(0, 3); [as U8: session]; body.trim(4)])
          _invalid(h, wire, raw)
        end
      end
    end
    let first = f.first()
    for code in [as U64: 3; 257].values() do
      _invalid(h, wire, _WideRecovery.report(5, [0xc0], code, first))
    end
    _invalid(h, wire, _WideRecovery.report(5, [0xc0], 256, [0xc0]))
    let hello = f.hello().trim(4)
    for offset in [as USize: 4; 22; 40; 45].values() do
      // Both str8 and bin8 use one byte for the payload length.
      _invalid(h, wire, _string(hello, offset))
    end
    let cp = f.checkpoint().trim(4)
    _invalid(h, wire, _string(cp, 8))
    _invalid(h, wire, _string(cp, 44))
    for raw in
      [ as _Bytes:
        [as U8: 0x93; 1; 3; 5] // Replay END
        [as U8: 0x93; 1; 0xcd; 1; 34; 5]
        [as U8: 0x94; 1; 35; 5; 0xc0]
        [as U8: 0x94; 1; 36; 5; 0xc2]
        [as U8: 0x94; 1; 37; 5; 0]
        [as U8: 0x94; 1; 37; 5; 8]
        [as U8: 0x94; 1; 37; 5; 0xcd; 1; 1]
        [as U8: 0x94; 1; 37; 5; 0xa1; 120]
        [as U8: 0x97; 1; 33; 5; 1; 0xc0; 1; 0xc0]
        [as U8: 0x97; 1; 33; 5; 1; 0xc0; 2; 0xc0]
        [as U8: 0x97; 1; 33; 5; 1; 0xc0; 3; 0xc0]
        [as U8: 0x97; 1; 33; 5; 1; 0xc0; 0; 0xc2] ].values()
    do
      _invalid(h, wire, raw)
    end
    for prefix in
      [ as _Bytes:
        [as U8: 0x94; 1; 36; 5; 0xc2]
        [as U8: 0x97; 1; 33; 5; 0; 0xc0; 0]
        [as U8: 0x97; 1; 33; 5; 0; 0xc0; 1; 0xc2]
        [as U8: 0x97; 1; 33; 5; 0; 0xc0; 2; 0xc2] ].values()
    do
      _invalid(h, wire, _Join([prefix; first]))
    end
    let extra: _Bytes = [0x97; 1; 33; 5; 0; 0xc2]
    _invalid(h, wire, _Join([extra; first; [as U8: 0; 0xc0]]))
    _invalid(h, wire, _Join([[as U8: 0x94; 1; 35; 5; 0x96]; first.trim(1)]))

  fun _string(body: _Bytes, offset: USize): _Bytes =>
    _Join([body.trim(0, offset); [as U8: 0xd9]; body.trim(offset + 1)])

  fun _invalid(h: pt.TestHelper, wire: _ReceiverWire, body: _Bytes) =>
    h.assert_error({()? => _ReceiverWire.open(body)? })
    h.assert_error({()? => wire.decision(body)? })
    h.assert_error({()? => wire.reply(body)? })

class \nodoc\ iso _TestReceiverFraming is pt.UnitTest
  fun name(): String => "ledger/wire/framing"

  fun apply(h: pt.TestHelper) ? =>
    let all = _GreetingFixture.frames()
    let b = _SegmentFixture.binding()?
    let wire = _ReceiverWire(b, 5)?
    let head = _LedgerFixture.first(b, 2)
    let next = _LedgerFixture.second(b, 3)
    let p = _RestoreLedger(b, 5, head, _LedgerPrepared(next)) as _LedgerState
    let decided = p.abort(5, next) as _LedgerState
    let encoded: Array[_Bytes] val =
      [ _Join(wire.hello()?)
        _Join(wire.state(p, 0)?)
        _Join(wire.resolve(_WorkerDecision.genesis(b, 5))?)
        _Join(wire.resolve(_WorkerDecision.checkpoint(b, 5, next))?)
        _Join(wire.ready(decided)?)
        _Join(wire.reject(_LedgerDiverged)) ]
    h.assert_eq[USize](all.size(), encoded.size())
    let parser = _Frames(_ReceiverProtocol.hello())
    for (index, raw) in encoded.pairs() do
      var i: USize = 0
      while i < raw.size() do
        parser.append(raw.trim(0, i))
        h.assert_true(parser.next() is None)
        h.assert_eq[Bool](i == 0, parser.empty())
        parser.append(raw.trim(i))
        h.assert_array_eq[U8](all(index)?.trim(4), parser.next() as _Bytes)
        h.assert_true(parser.empty())
        i = i + 1
      end
    end
    for raw in encoded.values() do parser.append(raw) end
    parser.append("\x00\x00")
    for raw in all.values() do
      h.assert_array_eq[U8](raw.trim(4), parser.next() as _Bytes)
    end
    h.assert_true(parser.next() is None)
    h.assert_false(parser.empty())
    parser.append("\x00\x04")
    h.assert_true(parser.next() is None)
    h.assert_false(parser.empty())
    parser.append([as U8: 0x93; 1; 34; 5])
    h.assert_array_eq[U8]([0x93; 1; 34; 5], parser.next() as _Bytes)
    h.assert_true(parser.empty())
