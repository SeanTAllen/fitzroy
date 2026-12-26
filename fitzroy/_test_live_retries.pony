use pt = "pony_test"

class \nodoc\ iso _TestLiveRetries is pt.UnitTest
  fun name(): String => "ledger/live/retries"

  fun apply(h: pt.TestHelper) ? =>
    let f = _LiveCase(_ReceiverFixture.root(h)?)?
    let io = f.io
    let w = f.write()?
    io.reset()
    h.assert_true(f.ready.begin(f.k, 59) is _LedgerClosed)
    f.ready.dispose()
    f.ready.dispose()
    io.idle(h)
    h.assert_true(_WriterFixture.held(f.d))
    let worker = _LedgerFixture.copy(f.r)?
    let key = _Live.request(worker)
    let p = w.prepare(key, worker) as _PreparedLedger
    h.assert_true(p.receipt isnt worker)
    _LedgerFixture.check(h, worker, p.receipt)
    let before = _WriterInventory(f.d)?
    io.reset()
    h.assert_true(w.add(f.k, 3, 2, 3, []) is _LedgerClosed)
    h.assert_true(w.prepare(key, worker) is _LedgerClosed)
    w.dispose()
    w.dispose()
    let copy = _LedgerFixture.copy(f.r)?
    let repeated = p.repeat_prepare(_Live.request(copy), copy)
    h.assert_true(repeated is p.receipt)
    io.idle(h)
    before.check(h)?
    h.assert_true(_WriterFixture.held(f.d))
    h.assert_eq[USize](1, io.closes)
    h.assert_true(io.closed)
    let r = _Live.commit(p, f.r)?
    h.assert_true(r.state.head is p.receipt)
    let committed = _WriterInventory(f.d)?
    io.reset()
    let decision = _Live.decision(f.r)?
    h.assert_true(p.commit(decision) is _LedgerClosed)
    h.assert_true(p.repeat_prepare(key, worker) is _LedgerClosed)
    p.dispose()
    p.dispose()
    h.assert_true(r.repeat_commit(decision) is p.receipt)
    io.idle(h)
    committed.check(h)?
    h.assert_true(_WriterFixture.held(f.d))
    let last = _Live.empty(r, 7)?
    let filtered = _Live.seal(f.s.binding, 3, f.r, 7, 7, [])?
    _Live.expect(f.s, 7, filtered, [])
    h.assert_eq[USize](2, io.closes)
    h.assert_true(io.closed and io.locked)
    io.reset()
    h.assert_true(r.repeat_commit(decision) is _LedgerClosed)
    r.dispose()
    h.assert_true(last.repeat_commit(decision) is _LedgerConflict)
    io.idle(h)
    _Resolution.check(h, f.s, 3, 2, None)?
    _previous(h)?
    _cancel(h)?
    _replacement(h)?

  fun _previous(h: pt.TestHelper) ? =>
    let f = _LiveCase(_ReceiverFixture.root(h)?)?
    let decision = _Live.decision(f.r)?
    let ready = f.commit()?
    let next = _Live.seal(f.s.binding, 3, f.r, 7, 7, [])?
    let k = _Live.request(next)
    let p = _Live.start(ready, k, 0)?.prepare(k, next) as _PreparedLedger
    let before = _WriterInventory(f.d)?
    f.io.reset()
    h.assert_true(p.commit(decision) is _LedgerConflict)
    f.io.idle(h)
    before.check(h)?
    _Resolution.check(h, f.s, 3, 1, _LedgerPrepared(next), _AtAttempt)?

  fun _cancel(h: pt.TestHelper) ? =>
    for prepared in [false; true].values() do
      let f = _LiveCase(_ReceiverFixture.root(h)?)?
      let w = f.write()?
      if prepared then
        let p = w.prepare(f.k, f.r) as _PreparedLedger
        p.dispose()
        p.dispose()
        h.assert_true(p.commit(_Live.decision(f.r)?) is _LedgerClosed)
        _Resolution.check(h, f.s, 3, 0, _LedgerPrepared(f.r), _AtAttempt)?
      else
        let before = _WriterInventory(f.d)?
        w.dispose()
        w.dispose()
        before.check(h)?
        h.assert_true(w.prepare(f.k, f.r) is _LedgerClosed)
        _Resolution.check(h, f.s, 3, 0, None)?
      end
      h.assert_eq[USize](1, f.io.closes)
      h.assert_true(f.io.closed and f.io.locked)
      _Live.ready(f.d, 4)?.dispose()
      h.assert_false(_ReceiverFixture.path(f.d, "attempt.3.1")?.exists())
      let next = if prepared then _LedgerAborted(f.r) end
      _Resolution.check(h, f.s, 4, 0, next)?
    end

  fun _replacement(h: pt.TestHelper) ? =>
    for op in ["prepare"; "commit"; "previous"].values() do
      let f = _LiveCase(_ReceiverFixture.root(h)?)?
      let ready = f.commit()?
      let b = f.s.binding
      let old = _Live.seal(b, 3, f.r, 7, 7, [])?
      let original = _Live.request(old)
      let attempt = _Live.start(ready, original, 0)?
      let pending = attempt.prepare(original, old) as _PreparedLedger
      pending.dispose()
      _Live.ready(f.d, 4, f.r)?.dispose()
      _Resolution.check(h, f.s, 4, 1, _LedgerAborted(old))?
      let replacement = _Live.ready(f.d, 5, f.r)?
      let current = _Live.seal(b, 5, f.r, 7, 7, [])?
      let key = _Live.request(current)
      let active = _Live.start(replacement, key, 0)?
      let p = active.prepare(key, current) as _PreparedLedger
      let before = _WriterInventory(f.d)?
      h.assert_true(pending.commit(_Live.decision(old)?) is _LedgerClosed)
      pending.dispose()
      h.assert_true(_WriterFixture.held(f.d))
      match op
      | "prepare" => h.assert_true(p.repeat_prepare(key, old) is _LedgerStale)
      | "commit" =>
        h.assert_true(p.commit(_LiveCommit(key, old)) is _LedgerStale)
      | "previous" =>
        h.assert_true(p.commit(_Live.decision(f.r)?) is _LedgerStale)
      end
      before.check(h)?
      _Resolution.check(h, f.s, 5, 1, _LedgerPrepared(current), _AtAttempt)?
      _Live.ready(f.d, 6, current)?.dispose()
      _Live.expect(f.s, 7, current, [])
      _Resolution.check(h, f.s, 6, 2, None)?
    end
