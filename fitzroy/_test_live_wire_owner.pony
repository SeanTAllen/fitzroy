use pt = "pony_test"

class \nodoc\ iso _TestLiveWireOwner is pt.UnitTest
  fun name(): String => "ledger/wire/live/owner"

  fun apply(h: pt.TestHelper) ? =>
    let b = _SegmentFixture.binding()?
    let wire = _LiveWire(_ReceiverWire(b, 5)?)
    let f = _LedgerFixture
    let r = f.second(b, 5)
    let key = _LedgerRequest(b, 5, 2)
    let copy = f.copy(r)?
    let equivalent = _LedgerRequest(copy.binding, 5, 2)
    _round(h, wire, equivalent, copy, b)?
    for session in [as U64: 0; 4; 6; 0x8000_0000_0000_0005].values() do
      _key(h, wire, _LedgerRequest(b, session, 2), r)
      _proof(h, wire, key, f.second(b, session))
      _invalid(h, wire, 5, 2, f.second(b, session))
    end
    _key(h, wire, _LedgerRequest(b, 5, 0), r)
    let high: U64 = 0x8000_0000_0000_0002
    _proof(h, wire, _LedgerRequest(b, 5, high), r)
    _invalid(h, wire, 5, high, r)
    let invalid = f.second(b, 5 where pos = 10)
    _proof(h, wire, key, invalid)
    _invalid(h, wire, 5, 2, invalid)

    let prior = _LiveWire(_ReceiverWire(b, 4)?)
    let old = f.second(b, 4)
    _round(h, prior, _LedgerRequest(b, 4, 2), old, b)?
    _invalid(h, wire, 4, 2, old)
    let alias': U64 = 0x8000_0000_0000_0005
    let high_wire = _LiveWire(_ReceiverWire(b, alias')?)
    let high_key = _LedgerRequest(b, alias', 2)
    _round(h, high_wire, high_key, f.second(b, alias'), b)?
    _invalid(h, wire, alias', 2, f.second(b, alias'))
    let id = f.bytes(2, 16)
    for other in
      [ _LedgerBinding(id, b.lineage, b.stream, b.schema)?
        _LedgerBinding(b.receiver, id, b.stream, b.schema)?
        _LedgerBinding(b.receiver, b.lineage, "in", b.schema)?
        _LedgerBinding(b.receiver, b.lineage, b.stream, "diff")? ].values()
    do
      let foreign = _LedgerRequest(other, 5, 2)
      let second = _LiveWire(_ReceiverWire(other, 5)?)
      let alt = f.second(other, 5)
      _key(h, wire, foreign, r)
      _proof(h, wire, key, alt)
      let bytes = _Join(wire.prepare(key, r)?)
      h.assert_array_eq[U8](bytes, _Join(second.prepare(foreign, alt)?))
      for channel in [wire; second; wire].values() do
        let prep = channel.request(bytes.trim(4))? as _ReceiverPrepare
        let pinned = if channel is wire then b else other end
        h.assert_true(prep.request.binding is pinned)
        h.assert_true(prep.receipt.binding is pinned)
      end
    end

  fun _key(
    h: pt.TestHelper,
    wire: _LiveWire,
    k: _LedgerRequest,
    r: _LedgerReceipt)
  =>
    h.assert_error({()? => wire.data(k, 1, 1, 1, [])? })
    h.assert_error({()? => wire.credit(k, 1)? })
    _proof(h, wire, k, r)

  fun _proof(
    h: pt.TestHelper,
    wire: _LiveWire,
    k: _LedgerRequest,
    r: _LedgerReceipt)
  =>
    h.assert_error({()? => wire.prepare(k, r)? })
    h.assert_error({()? => wire.yes(k, r)? })
    h.assert_error({()? => wire.commit(_LiveCommit(k, r))? })
    h.assert_error({()? => wire.committed(k, r)? })

  fun _invalid(
    h: pt.TestHelper,
    wire: _LiveWire,
    session: U64,
    cp: U64,
    r: _LedgerReceipt)
  =>
    let w = _WideRecovery
    for kind in [as U64: 40; 41; 42; 43].values() do
      let out = w.header(5, kind, session)
      w.uint(out, cp)
      out.write(w.receipt(r))
      let body = _Join(out.done())
      let desc: String =
        "kind " + kind.string() + " session " + session.string() +
          " checkpoint " + cp.string() + " epoch " + r.epoch.string()
      h.assert_error({()? => wire.request(body)? }, desc)
      h.assert_error({()? => wire.reply(body)? }, desc)
    end

  fun _round(
    h: pt.TestHelper,
    wire: _LiveWire,
    k: _LedgerRequest,
    r: _LedgerReceipt,
    b: _LedgerBinding)
    ?
  =>
    let data = _Join(wire.data(k, 1, 1, 1, [])?)
    let credit = _Join(wire.credit(k, 1)?)
    let prepare = _Join(wire.prepare(k, r)?)
    let yes = _Join(wire.yes(k, r)?)
    let commit = _Join(wire.commit(_LiveCommit(k, r))?)
    let committed = _Join(wire.committed(k, r)?)
    let d = wire.request(data.trim(4))? as _ReceiverData
    let c = wire.reply(credit.trim(4))? as _ReceiverCredit
    let p = wire.request(prepare.trim(4))? as _ReceiverPrepare
    let y = wire.reply(yes.trim(4))? as _ReceiverYes
    let a = wire.request(commit.trim(4))? as _LiveCommit
    let z = wire.reply(committed.trim(4))? as _ReceiverCommitted
    for actual in
      [ d.request; c.request; p.request; y.request
        a.request; z.request ].values()
    do
      _LiveFixture.key(h, _LedgerRequest(b, k.session, k.cp_id), actual)
    end
    for actual in [p.receipt; y.receipt; a.receipt; z.receipt].values() do
      h.assert_true(actual.binding is b)
      _LedgerFixture.check(h, r, actual)
    end
