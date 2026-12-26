use pt = "pony_test"

class \nodoc\ iso _TestLedgerDecision is pt.UnitTest
  fun name(): String => "ledger/resolution/decision"

  fun apply(h: pt.TestHelper) ? =>
    let f = _ReceiverFixture
    let d = f.root(h)?
    let s = _History(d)?
    s.add(2, 1, 2, ["value".array()])?
    let r = s.receipts(0)?
    let pending = _LedgerPrepared(r)
    let b = s.binding
    let other = _Resolution.other(b)?
    _WriterFixture.move(s, 1, "attempt.2.1")?
    s.put(_RestoreLedger(b, 2, None, pending) as _LedgerState)?
    let io = _ResolutionProbe(d)
    let v = _Resolution.open(d, io)?
    let first = v.fence(b, 3) as _FencedLedger
    _CheckManifest.check(h, b, 3, None, pending, first.state)?
    io.reset()
    h.assert_true(v.fence(b, 4) is _LedgerClosed)
    v.dispose()
    io.idle(h)
    h.assert_true(_WriterFixture.held(d))
    // Disconnecting without evidence must leave the preparation intact.
    first.dispose()
    _Resolution.check(h, s, 3, 0, pending, _AtAttempt)?
    let later = _ResolutionProbe(d)
    let active = _Resolution.session(d, 4, later)?
    let delayed = _WorkerDecision.genesis(b, 3)
    h.assert_true(first.reconcile(delayed) is _LedgerClosed)
    first.dispose()
    io.idle(h)
    h.assert_true(_WriterFixture.held(d))
    let before = _WriterInventory(d)?
    h.assert_true(active.reconcile(delayed) is _LedgerStale)
    later.idle(h)
    before.check(h)?
    _Resolution.check(h, s, 4, 0, pending, _AtAttempt)?
    _reject(h, s, 5, _WorkerDecision.checkpoint(b, 4, r), _LedgerStale)?
    _reject(h, s, 6, _WorkerDecision.genesis(b, 7), _LedgerStale)?
    _reject(h, s, 7, _WorkerDecision.checkpoint(b, 8, r), _LedgerStale)?
    _reject(h, s, 8, _WorkerDecision.genesis(other, 8), _LedgerMismatch)?
    _reject(h, s, 9, _WorkerDecision.checkpoint(other, 9, r), _LedgerMismatch)?
    let foreign = _WorkerDecision.checkpoint(b, 10, _LedgerFixture.first(other))
    _reject(h, s, 10, foreign, _LedgerMismatch)?
    let current = _WorkerDecision.checkpoint(b, 11, _LedgerFixture.first(b, 11))
    _reject(h, s, 11, current, _LedgerStale)?
    let bad = _WorkerDecision.checkpoint(b, 12, _LedgerFixture.first(b, 0))
    _reject(h, s, 12, bad, _LedgerInvalid)?
    let alt = _LedgerReceipt(b, 2, 1, 0, r.previous, 2, 1, _DigestBytes.zero())
    _reject(h, s, 13, _WorkerDecision.checkpoint(b, 13, alt), _LedgerDiverged)?
    let end' = _ResolutionProbe(d)
    let last = _Resolution.session(d, 14, end')?
    let exact = _WorkerDecision.checkpoint(b, 14, r)
    let ready = last.reconcile(exact) as _ReadyLedger
    end'.reset()
    h.assert_true(last.reconcile(exact) is _LedgerClosed)
    last.dispose()
    last.dispose()
    end'.idle(h)
    h.assert_true(_WriterFixture.held(d))
    ready.dispose()
    let newer = _Resolution.open(d)?
    ready.dispose()
    h.assert_true(_WriterFixture.held(d))
    newer.dispose()
    _Resolution.check(h, s, 14, 1, None)?
    let same = _ResolutionProbe(d)
    let resumed = _Resolution.session(d, 15, same)?
    h.assert_true(resumed.reconcile(exact) is _LedgerStale)
    same.idle(h)
    _Resolution.check(h, s, 15, 1, None)?
    _genesis(h)?

  fun _genesis(h: pt.TestHelper) ? =>
    let d = _ReceiverFixture.root(h)?
    let s = _WriterFixture.seed(d, false)?
    let probe = _ResolutionProbe(d)
    let waiting = _Resolution.session(d, 101, probe)?
    let before = _WriterInventory(d)?
    let genesis = _WorkerDecision.genesis(s.binding, 101)
    h.assert_true(waiting.reconcile(genesis) is _LedgerDiverged)
    h.assert_true(waiting.reconcile(genesis) is _LedgerClosed)
    probe.idle(h)
    before.check(h)?
    let pending = _LedgerPrepared(s.receipts(1)?)
    _Resolution.check(h, s, 101, 1, pending, _AtAttempt)?

  fun _reject(
    h: pt.TestHelper,
    s: _History,
    epoch: U64,
    worker: _WorkerDecision,
    expected: _LedgerError)
    ?
  =>
    let io = _ResolutionProbe(s.dir)
    let waiting = _Resolution.session(s.dir, epoch, io)?
    let before = _WriterInventory(s.dir)?
    h.assert_is[_LedgerError](
      expected, waiting.reconcile(worker) as _LedgerError)
    h.assert_true(waiting.reconcile(worker) is _LedgerClosed)
    io.idle(h)
    before.check(h)?
    let p = _LedgerPrepared(s.receipts(0)?)
    _Resolution.check(h, s, epoch, 0, p, _AtAttempt)?
