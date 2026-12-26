use pt = "pony_test"

class \nodoc\ iso _TestReceiverAuthority is pt.UnitTest
  fun name(): String => "ledger/wire/authority"

  fun apply(h: pt.TestHelper) ? =>
    let f = _LedgerFixture
    let b = _SegmentFixture.binding()?
    let wire = _ReceiverWire(b, 5)?
    let head = f.first(b, 2)
    let pending = _LedgerPrepared(f.second(b, 3))
    let aborted = _LedgerAborted(pending.receipt)
    let unready = _LedgerState._create(b, 5, head, pending)
    h.assert_error({()? => wire.ready(unready)? })
    let initial = _LedgerState._create(b, 5, None, _LedgerPrepared(head))
    h.assert_error({()? => wire.ready(initial)? })
    let copy = f.copy(head)?
    let equal = _LedgerState._create(copy.binding, 5, copy, aborted)
    wire.ready(equal)?
    wire.state(equal, 19)?
    wire.resolve(_WorkerDecision.checkpoint(copy.binding, 5, copy))?
    for session in [as U64: 0; 4; 6].values() do
      _bad_owner(h, wire, b, session, head)
    end
    let other = f.bytes(33, 16)
    for foreign in
      [ _LedgerBinding(other, b.lineage, b.stream, b.schema)?
        _LedgerBinding(b.receiver, other, b.stream, b.schema)?
        _LedgerBinding(b.receiver, b.lineage, "other", b.schema)?
        _LedgerBinding(b.receiver, b.lineage, b.stream, "other")? ].values()
    do
      _bad_owner(h, wire, foreign, 5, head)
      let second = _ReceiverWire(foreign, 5)?
      let local = f.first(foreign, 2)
      let left = _WorkerDecision.checkpoint(b, 5, head)
      let right = _WorkerDecision.checkpoint(foreign, 5, local)
      let raw = _Join(wire.resolve(left)?)
      h.assert_array_eq[U8](raw, _Join(second.resolve(right)?))
      h.assert_error({()? => second.resolve(left)? })
      h.assert_error({()? => wire.resolve(right)? })
      let nested = _WorkerDecision.checkpoint(b, 5, local)
      h.assert_error({()? => wire.resolve(nested)? })
      let one = _ReceiverWire.open(_Join(wire.hello()?).trim(4))?
      let two = _ReceiverWire.open(_Join(second.hello()?).trim(4))?
      for channel in [one; two; one].values() do
        let r = channel.decision(raw.trim(4))?.receipt as _LedgerReceipt
        h.assert_true(r.binding is channel.binding)
      end
      _reject_state(h, wire, _LedgerState._create(b, 5, local, None))
      let next = f.second(foreign, 3)
      let prep = _LedgerState._create(b, 5, head, _LedgerPrepared(next))
      let abort = _LedgerState._create(b, 5, head, _LedgerAborted(next))
      _reject_state(h, wire, prep)
      _reject_state(h, wire, abort)
    end

  fun _bad_owner(
    h: pt.TestHelper,
    wire: _ReceiverWire,
    b: _LedgerBinding,
    session: U64,
    head: _LedgerReceipt)
  =>
    let genesis = _WorkerDecision.genesis(b, session)
    let decision = _WorkerDecision.checkpoint(b, session, head)
    h.assert_error({()? => wire.resolve(genesis)? })
    h.assert_error({()? => wire.resolve(decision)? })
    _reject_state(h, wire, _LedgerState._create(b, session, None, None))

  fun _reject_state(h: pt.TestHelper, wire: _ReceiverWire, s: _LedgerState) =>
    h.assert_error({()? => wire.state(s, 0)? })
    h.assert_error({()? => wire.ready(s)? })
