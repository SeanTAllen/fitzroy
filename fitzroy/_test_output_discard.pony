use pt = "pony_test"

class \nodoc\ iso _TestOutputDiscard is pt.UnitTest
  fun name(): String => "ledger/output/discard"

  fun apply(h: pt.TestHelper) ? =>
    let b = _SegmentFixture.binding()?
    let first = _LedgerFixture.first(b, 2)
    let second = _LedgerFixture.second(b, 3)
    let bad = _LedgerFixture.second(b, 3 where digest = _LedgerFixture.bytes(8))
    let other = _Resolution.other(b)?
    for r in
      [ _LedgerFixture.first(other); _LedgerFixture.first(b, 0)
        _LedgerFixture.first(b, 5); _LedgerFixture.first(b, 6)
        second ].values()
    do
      _invalid(h, _WorkerDecision.genesis(b, 5, r))?
    end
    for r in
      [ first; _LedgerFixture.second(b, 1); _LedgerFixture.second(other, 3)
        _LedgerFixture.second(b, 3 where base = 9)
        _LedgerFixture.second(b, 3 where previous = _LedgerFixture.bytes(9))
        _LedgerFixture.second(b, 3 where pos = 10) ].values()
    do
      _invalid(h, _WorkerDecision.checkpoint(b, 5, first, r))?
    end
    let fresh = _WorkerDecision.genesis(b, 5, first)
    let current = _WorkerDecision.checkpoint(b, 5, first, second)
    _states(h, fresh, _LedgerFixture.first(b, 3))?
    _states(h, current, bad)?
    // Both heads have the same position and digest but different epochs.
    _reject(h, current, _LedgerFixture.first(b, 1), _LedgerPrepared(second))?
    _reject(h, fresh, first, None)?
    _reject(h, current, None, _LedgerPrepared(first))?

  fun _invalid(h: pt.TestHelper, d: _WorkerDecision) ? =>
    let f = _TestOutputFixture(h)?
    let e = f.failed(f.worker.start(d), "start")?
    h.assert_true(e.cause is _LedgerInvalid)
    h.assert_eq[U64]((d.discard as _LedgerReceipt).cp_id, e.checkpoint as U64)

  fun _states(h: pt.TestHelper, d: _WorkerDecision, other: _LedgerReceipt) ? =>
    let extra = d.discard as _LedgerReceipt
    let prior = d.receipt
    _reject(h, d, prior, None)?
    _reject(h, d, prior, _LedgerPrepared(other))?
    _reject(h, d, prior, _LedgerAborted(other))?
    let malformed = _TestOutputFixture(h)?
    malformed.worker.start(d) as _OutputOffer
    let err = malformed.failed(malformed.worker.reply([]), "hello")?
    h.assert_eq[U64](extra.cp_id, err.checkpoint as U64)
    for next in [_LedgerPrepared(extra); _LedgerAborted(extra)].values() do
      for order in [as U64: 0; 3].values() do
        let f = _TestOutputFixture(h, 5, order)?
        f.worker.start(d) as _OutputOffer
        let state = f.wire.state(f.state(prior, next)?, 19)?
        let resolve = f.respond(state, true)?
        let decoded = f.wire.decision(f.packet(resolve)?)?
        f.same(prior, decoded.receipt)
        h.assert_true(decoded.discard is None)
        let reply = f.wire.ready(f.state(prior, _LedgerAborted(extra))?)?
        let ready = f.respond(reply)? as _OutputReady
        h.assert_is[_WorkerDecision](d, ready.startup as _WorkerDecision)
        h.assert_eq[U64](19, ready.quota)
        h.assert_true(ready.state.next is None)
        f.same(prior, ready.state.head)
      end
    end

  fun _reject(
    h: pt.TestHelper,
    d: _WorkerDecision,
    head: (_LedgerReceipt | None),
    next: _LedgerNext)
    ?
  =>
    let f = _TestOutputFixture(h)?
    f.worker.start(d) as _OutputOffer
    let body = f.body(f.wire.state(f.state(head, next)?, 13)?)?
    let e = f.failed(f.worker.reply(body), "hello")?
    h.assert_true(e.cause is _LedgerDiverged)
    h.assert_eq[U64]((d.discard as _LedgerReceipt).cp_id, e.checkpoint as U64)
