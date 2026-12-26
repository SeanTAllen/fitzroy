use pt = "pony_test"

class \nodoc\ iso _TestOutputRecovery is pt.UnitTest
  fun name(): String => "ledger/output/recovery"

  fun apply(h: pt.TestHelper) ? =>
    let b = _SegmentFixture.binding()?
    let first = _LedgerFixture.first(b, 2)
    let second = _LedgerFixture.second(b, 3)
    let other = _Resolution.other(b)?
    for d in
      [ _WorkerDecision.genesis(other, 5); _WorkerDecision.genesis(b, 6)
        _WorkerDecision.checkpoint(b, 5, _LedgerFixture.first(other))
        _WorkerDecision.checkpoint(b, 5, _LedgerFixture.first(b, 0))
        _WorkerDecision.checkpoint(b, 5, _LedgerFixture.first(b, 5))
        _WorkerDecision.checkpoint(b, 5, _LedgerFixture.first(b, 6)) ].values()
    do
      let c = _TestOutputFixture(h)?
      let err = c.failed(c.worker.start(d), "start")?
      h.assert_true(err.cause is _LedgerInvalid)
      match d.receipt
      | let r: _LedgerReceipt =>
        h.assert_eq[U64](r.cp_id, err.checkpoint as U64)
      else h.assert_true(err.checkpoint is None)
      end
    end
    _recover(h, None, first)?
    _recover(h, first, second)?
    let diff =
      _LedgerFixture.second(b, 3 where digest = _LedgerFixture.bytes(9))
    _reject(h, first, _LedgerPrepared(second), diff)?
    _reject(h, second, None, diff)?
    _reject(h, first, None, None where cp = 1)?
    _reject(h, first, _LedgerPrepared(second), None where cp = 2)?
    let dup = _TestOutputFixture(h)?
    dup.hello()?
    let pending = dup.state(None, _LedgerPrepared(first))?
    let bytes = dup.body(dup.wire.state(pending, 0)?)?
    h.assert_true(dup.worker.reply(bytes) is None)
    let duplicate = dup.failed(dup.worker.reply(bytes), "hello")?
    h.assert_eq[U64](1, duplicate.checkpoint as U64)
    let early = _TestOutputFixture(h)?
    early.hello()?
    h.assert_true(early.worker.reply(bytes) is None)
    let refused = early.failed(early.worker.record(1, []), "data")?
    h.assert_eq[U64](1, refused.checkpoint as U64)
    h.assert_eq[U64](1, refused.frame as U64)
    _reject(h, None, None, second)?
    _mismatch(h, second, diff, second.position)?
    _mismatch(h, second, None, second.position)?
    _mismatch(h, None, second, 0)?
    _mismatch(h, second, first, second.position)?
    let abort = _TestOutputFixture(h)?
    abort.hello()?
    abort.resolve(pending, None, 59)?
    let answer = abort.body(abort.wire.ready(abort.state(second)?)?)?
    let failed = abort.failed(abort.worker.reply(answer), "resolve")?
    h.assert_true(failed.cause is _LedgerDiverged)
    h.assert_eq[U64](1, failed.checkpoint as U64)

  fun _mismatch(
    h: pt.TestHelper,
    saved: (_LedgerReceipt | None),
    claimed: (_LedgerReceipt | None),
    position: U64)
    ?
  =>
    for order in [as U64: 0; 3].values() do
      let c = _TestOutputFixture(h, 5, order)?
      c.hello(saved)?
      c.resolve(c.state(saved)?, saved, 59)?
      if order == 0 then h.assert_true(c.worker.sent() is None) end
      let answer = c.body(c.wire.ready(c.state(claimed)?)?)?
      let err = c.failed(c.worker.reply(answer), "resolve")?
      h.assert_true(err.cause is _LedgerDiverged)
      h.assert_eq[U64](2, err.checkpoint as U64)
      let d = _TestOutputFixture(h, 5, order)?
      d.start(saved)?
      d.worker.finish(position) as _OutputOffer
      if order == 0 then h.assert_true(d.worker.sent() is None) end
      let body = d.body(d.live.drained(d.state(claimed)?)?)?
      let failure = d.failed(d.worker.reply(body), "end")?
      h.assert_true(failure.cause is _LedgerConflict)
      h.assert_eq[U64](2, failure.checkpoint as U64)
    end

  fun _recover(
    h: pt.TestHelper,
    head: (_LedgerReceipt | None),
    next: _LedgerReceipt)
    ?
  =>
    let pending = _LedgerPrepared(next)
    let aborted = _LedgerAborted(next)
    for extra in [as _LedgerNext: None; pending; aborted].values() do
      let c = _TestOutputFixture(h, 5, 1)?
      c.hello(head)?
      c.resolve(c.state(head, extra)?, head, 0)?
      h.assert_true(c.ready(head, 0)?.can_advance())
      c.drain(head)?
    end
    let claim = _TestOutputFixture(h, 5, 2)?
    claim.hello(next)?
    claim.resolve(claim.state(head, pending)?, next, 0)?
    claim.ready(next, 0)?
    claim.drain(next)?
    _reject(h, head, aborted, next)?
    _reject(h, head, None, next)?

  fun _reject(
    h: pt.TestHelper,
    head: (_LedgerReceipt | None),
    next: _LedgerNext,
    decision: (_LedgerReceipt | None),
    cp: (U64 | None) = None)
    ?
  =>
    for early in [true; false].values() do
      let c = _TestOutputFixture(h)?
      c.hello(decision)?
      if not early then h.assert_true(c.worker.sent() is None) end
      let state = c.body(c.wire.state(c.state(head, next)?, 59)?)?
      let err = c.failed(c.worker.reply(state), "hello")?
      match cp
      | let n: U64 => h.assert_eq[U64](n, err.checkpoint as U64)
      end
      h.assert_true(err.cause is _LedgerDiverged)
    end
