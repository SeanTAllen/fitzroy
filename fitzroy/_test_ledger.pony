use pt = "pony_test"

primitive \nodoc\ _LedgerFixture
  fun bytes(value: U8, size: USize = 32): _Bytes =>
    recover val Array[U8].init(value, size) end

  fun owner(): _LedgerBinding ? =>
    _LedgerBinding(bytes(1, 16), bytes(2, 16), "in", "out")?

  fun first(b: _LedgerBinding, epoch: U64 = 1): _LedgerReceipt =>
    _LedgerReceipt(b, epoch, 1, 0, bytes(0), 10, 2, bytes(3))

  fun second(
    b: _LedgerBinding,
    epoch: U64 = 1,
    cp: U64 = 2,
    base: U64 = 10,
    previous: _Bytes = _LedgerFixture.bytes(3),
    pos: U64 = 20,
    count: U64 = 5,
    digest: _Bytes = _LedgerFixture.bytes(4))
    : _LedgerReceipt
  =>
    _LedgerReceipt(b, epoch, cp, base, previous, pos, count, digest)

  fun copy(r: _LedgerReceipt): _LedgerReceipt ? =>
    let b = r.binding
    let binding =
      _LedgerBinding(
        b.receiver.clone(),
        b.lineage.clone(),
        b.stream.clone(),
        b.schema.clone())?
    _LedgerReceipt(
      binding,
      r.epoch,
      r.cp_id,
      r.base,
      r.previous.clone(),
      r.position,
      r.count,
      r.digest.clone())

  fun check(
    h: (pt.TestHelper | pt.PropertyHelper),
    expected: _LedgerReceipt,
    actual: _LedgerReceipt)
  =>
    h.assert_array_eq[U8](expected.binding.lineage, actual.binding.lineage)
    h.assert_array_eq[U8](expected.binding.receiver, actual.binding.receiver)
    h.assert_eq[String](expected.binding.stream, actual.binding.stream)
    h.assert_eq[String](expected.binding.schema, actual.binding.schema)
    h.assert_eq[U64](expected.epoch, actual.epoch)
    h.assert_eq[U64](expected.cp_id, actual.cp_id)
    h.assert_eq[U64](expected.base, actual.base)
    h.assert_array_eq[U8](expected.previous, actual.previous)
    h.assert_eq[U64](expected.position, actual.position)
    h.assert_eq[U64](expected.count, actual.count)
    h.assert_array_eq[U8](expected.digest, actual.digest)

class \nodoc\ iso _TestLedgerBinding is pt.UnitTest
  fun name(): String => "ledger/binding"

  fun apply(h: pt.TestHelper) ? =>
    let b = _LedgerFixture.owner()?
    let tail_id: _Bytes = recover val Array[U8].init(0, 15) .> push(1) end
    let max: String = "a".repeat_str(1_048_576)
    let over: String = max + "b"
    _LedgerBinding(tail_id, tail_id, max, max)?
    for bad in
      [ _LedgerFixture.bytes(0, 16)
        _LedgerFixture.bytes(1, 15)
        _LedgerFixture.bytes(1, 17) ].values()
    do
      h.assert_error({()? => _LedgerBinding(bad, b.lineage, "in", "out")? })
      h.assert_error({()? => _LedgerBinding(b.receiver, bad, "in", "out")? })
    end
    for name' in [""; over].values() do
      h.assert_error({()? => _LedgerBinding(tail_id, tail_id, name', "x")? })
      h.assert_error({()? => _LedgerBinding(tail_id, tail_id, "x", name')? })
    end

    h.assert_true(_RestoreLedger(b, 0, None, None) is _LedgerInvalid)
    let state = _RestoreLedger(b, 2, None, None) as _LedgerState
    for epoch in [as U64: 0; 1; 2].values() do
      h.assert_true(state.reconnect(b, epoch) is _LedgerStale)
    end
    let top = U64.max_value()
    let copy = _LedgerFixture.owner()?
    let last = state.reconnect(copy, top) as _LedgerState
    h.assert_eq[U64](top, last.fence)
    h.assert_true((last.head is None) and (last.next is None))
    h.assert_true(last.reconnect(copy, 0) is _LedgerStale)
    h.assert_true(_LedgerRecovery(last, copy, top, None) is _LedgerReady)
    for other in
      [ _LedgerBinding(tail_id, b.lineage, "in", "out")?
        _LedgerBinding(b.receiver, tail_id, "in", "out")?
        _LedgerBinding(b.receiver, b.lineage, "in2", "out")?
        _LedgerBinding(b.receiver, b.lineage, "in", "out2")? ].values()
    do
      let receipt = _LedgerFixture.first(other, 2)
      h.assert_true(state.reconnect(other, 3) is _LedgerMismatch)
      h.assert_true(state.prepare(2, receipt) is _LedgerMismatch)
      h.assert_true(last.commit(top, receipt) is _LedgerMismatch)
      h.assert_true(last.abort(top, receipt) is _LedgerMismatch)
      h.assert_true(_LedgerRecovery(last, other, top, None) is _LedgerMismatch)
      h.assert_true(_LedgerRecovery(last, b, top, receipt) is _LedgerMismatch)
      h.assert_true(_RestoreLedger(b, 2, receipt, None) is _LedgerMismatch)
      h.assert_true(
        _RestoreLedger(b, 2, None, _LedgerPrepared(receipt)) is _LedgerMismatch)
    end

class \nodoc\ iso _TestLedgerRestore is pt.UnitTest
  fun name(): String => "ledger/restore"

  fun apply(h: pt.TestHelper) ? =>
    let b = _LedgerFixture.owner()?
    let first = _LedgerFixture.first(b)
    let second = _LedgerFixture.second(b)
    let zero = _LedgerFixture.bytes(0)
    let max = U64.max_value()
    let count = max / 28
    let full = _LedgerFixture.second(b where count = count)
    let head =
      _RestoreLedger(b, 1, first, _LedgerPrepared(full)) as _LedgerState
    _LedgerFixture.check(h, full, (head.next as _LedgerPrepared).receipt)
    let last_position = _LedgerReceipt(b, 1, 1, 0, zero, max, 0, zero)
    let exhausted = _RestoreLedger(b, 1, last_position, None) as _LedgerState
    h.assert_true(exhausted.prepare(1, second) is _LedgerExhausted)
    let top = _LedgerReceipt(b, 1, max, max - 1, zero, max, 0, zero)
    _invalid_next(h, b, top, first)
    let final_state = _RestoreLedger(b, 1, top, None) as _LedgerState
    h.assert_true(final_state.prepare(1, first) is _LedgerExhausted)
    let penultimate =
      _LedgerReceipt(b, 1, max - 1, max - 2, zero, max - 1, 1, zero)
    let last = _RestoreLedger(b, 1, penultimate, None) as _LedgerState
    let pending = last.prepare(1, top) as _LedgerState
    let done = pending.commit(1, top) as _LedgerState
    _LedgerFixture.check(h, top, done.head as _LedgerReceipt)

    for bad in
      [ _LedgerFixture.second(b where epoch = 0)
        _LedgerFixture.second(b where epoch = 4)
        _LedgerFixture.second(b where cp = 0)
        _LedgerFixture.second(b where cp = 1)
        _LedgerReceipt(b, 1, 1, 0, zero, 0, 0, zero)
        _LedgerFixture.second(b where pos = 9)
        _LedgerFixture.second(b where count = count + 1)
        _LedgerReceipt(b, 1, 1, 1, zero, 2, 0, zero)
        _LedgerReceipt(b, 1, 1, 0, first.digest, 1, 0, zero)
        _LedgerReceipt(b, 1, max, max - 2, zero, max, 0, zero) ].values()
    do
      _invalid(h, b, first, bad)
    end
    for size in [as USize: 31; 33].values() do
      let short = _LedgerFixture.bytes(3, size)
      _invalid(h, b, first, _LedgerFixture.second(b where previous = short))
      _invalid(h, b, first, _LedgerFixture.second(b where digest = short))
    end
    for bad in
      [ _LedgerFixture.second(b where cp = 3)
        _LedgerFixture.second(b where base = 9)
        _LedgerFixture.second(b where previous = zero) ].values()
    do
      _invalid_next(h, b, first, bad)
    end
    _invalid_next(h, b, _LedgerFixture.first(b, 2), second)
    h.assert_true(
      _RestoreLedger(b, 1, first, _LedgerAborted(second)) is _LedgerInvalid)
    h.assert_true(
      _RestoreLedger(b, 3, None, _LedgerPrepared(second)) is _LedgerInvalid)
    let state = _RestoreLedger(b, 1, first, None) as _LedgerState
    h.assert_true(state.prepare(1, first) is _LedgerConflict)
    let malformed = _LedgerFixture.second(b where pos = 0)
    h.assert_true(state.prepare(1, malformed) is _LedgerInvalid)

  fun _invalid(
    h: pt.TestHelper,
    b: _LedgerBinding,
    first: _LedgerReceipt,
    bad: _LedgerReceipt)
  =>
    h.assert_true(_RestoreLedger(b, 3, bad, None) is _LedgerInvalid)
    _invalid_next(h, b, first, bad)

  fun _invalid_next(
    h: pt.TestHelper,
    b: _LedgerBinding,
    first: _LedgerReceipt,
    bad: _LedgerReceipt)
  =>
    h.assert_true(
      _RestoreLedger(b, 3, first, _LedgerPrepared(bad)) is _LedgerInvalid)
    h.assert_true(
      _RestoreLedger(b, 3, first, _LedgerAborted(bad)) is _LedgerInvalid)

class \nodoc\ iso _TestLedgerRetries is pt.UnitTest
  fun name(): String => "ledger/retries"

  fun apply(h: pt.TestHelper) ? =>
    let b = _LedgerFixture.owner()?
    let first = _LedgerFixture.first(b)
    let second = _LedgerFixture.second(b)
    let copy = _LedgerFixture.second(_LedgerFixture.owner()?)
    let empty = _RestoreLedger(b, 1, None, None) as _LedgerState
    h.assert_true(empty.commit(1, first) is _LedgerConflict)
    let started = empty.prepare(1, first) as _LedgerState
    let state = started.commit(1, first) as _LedgerState
    _LedgerFixture.check(h, first, state.head as _LedgerReceipt)
    h.assert_true(state.commit(1, second) is _LedgerConflict)
    h.assert_true(state.abort(1, second) is _LedgerStale)
    let pending = state.prepare(1, second) as _LedgerState
    h.assert_true(state.next is None)
    h.assert_true(pending.prepare(1, copy) is pending)
    h.assert_true(pending.abort(1, second) is _LedgerStale)
    h.assert_true(pending.commit(1, first) is _LedgerConflict)
    let live = pending.commit(1, copy) as _LedgerState
    _LedgerFixture.check(h, second, live.head as _LedgerReceipt)
    h.assert_true(live.next is None)
    h.assert_true(live.commit(1, second) is live)
    h.assert_true(live.prepare(1, second) is _LedgerConflict)

    let lost = pending.reconnect(b, 2) as _LedgerState
    let retry = lost.reconnect(b, 3) as _LedgerState
    _LedgerFixture.check(h, first, retry.head as _LedgerReceipt)
    _LedgerFixture.check(h, second, (retry.next as _LedgerPrepared).receipt)
    h.assert_true(retry.prepare(1, copy) is _LedgerStale)
    h.assert_true(retry.prepare(3, copy) is _LedgerStale)
    h.assert_true(retry.commit(1, copy) is _LedgerStale)
    h.assert_true(retry.abort(2, copy) is _LedgerStale)
    let rolled = retry.commit(3, copy) as _LedgerState
    _LedgerFixture.check(h, second, rolled.head as _LedgerReceipt)
    h.assert_true(rolled.abort(3, copy) is _LedgerConflict)
    h.assert_true(rolled.commit(1, copy) is _LedgerStale)
    h.assert_true(rolled.commit(3, second) is rolled)
    let aborted = retry.abort(3, copy) as _LedgerState
    h.assert_true(aborted.abort(3, second) is aborted)
    h.assert_true(aborted.abort(2, second) is _LedgerStale)
    h.assert_true(aborted.commit(3, second) is _LedgerConflict)
    h.assert_true(aborted.commit(3, first) is _LedgerConflict)
    h.assert_true(aborted.prepare(3, second) is _LedgerStale)
    _LedgerFixture.check(h, first, aborted.head as _LedgerReceipt)
    _LedgerFixture.check(h, copy, (aborted.next as _LedgerAborted).receipt)

    let different = _LedgerFixture.bytes(8)
    for changed in
      [ _LedgerFixture.second(b where epoch = 2)
        _LedgerFixture.second(b where cp = 3)
        _LedgerFixture.second(b where base = 11)
        _LedgerFixture.second(b where previous = different)
        _LedgerFixture.second(b where pos = 21)
        _LedgerFixture.second(b where count = 4)
        _LedgerFixture.second(b where digest = different) ].values()
    do
      h.assert_true(retry.commit(3, changed) is _LedgerConflict)
      h.assert_true(retry.abort(3, changed) is _LedgerConflict)
      h.assert_true(rolled.commit(3, changed) is _LedgerConflict)
      h.assert_true(aborted.abort(3, changed) is _LedgerConflict)
      h.assert_true(_LedgerRecovery(retry, b, 3, changed) is _LedgerDiverged)
    end
    let conflict = _LedgerFixture.second(b where count = 1)
    h.assert_true(pending.prepare(1, conflict) is _LedgerConflict)

    // A shorter checkpoint interval can end before the aborted attempt did.
    for replacement in
      [ _LedgerFixture.second(b, 3)
        _LedgerFixture.second(b, 3 where pos = 12, count = 0) ].values()
    do
      h.assert_true(retry.prepare(3, replacement) is _LedgerConflict)
      let again = aborted.prepare(3, replacement) as _LedgerState
      h.assert_true(again.commit(3, copy) is _LedgerConflict)
      h.assert_true(again.abort(3, copy) is _LedgerConflict)
      let committed = again.commit(3, replacement) as _LedgerState
      _LedgerFixture.check(h, replacement, committed.head as _LedgerReceipt)
      let third =
        _LedgerReceipt(
          b, 3, 3, replacement.position, replacement.digest, 21, 0, different)
      let more = committed.prepare(3, third) as _LedgerState
      _LedgerFixture.check(h, third, (more.next as _LedgerPrepared).receipt)
      let rebuilt = _RestoreLedger(b, 3, again.head, again.next) as _LedgerState
      let reopened = rebuilt.reconnect(b, 4) as _LedgerState
      h.assert_true(reopened.commit(4, copy) is _LedgerConflict)
      h.assert_true(reopened.abort(4, copy) is _LedgerConflict)
      let resolved = reopened.commit(4, replacement) as _LedgerState
      _LedgerFixture.check(h, replacement, resolved.head as _LedgerReceipt)
    end

class \nodoc\ iso _TestLedgerRecovery is pt.UnitTest
  fun name(): String => "ledger/reconcile"

  fun apply(h: pt.TestHelper) ? =>
    let b = _LedgerFixture.owner()?
    let first = _LedgerFixture.first(b)
    let second = _LedgerFixture.second(b)
    _CheckRecovery(h, None, first, 2)?
    _CheckRecovery(h, first, second, 2)?
    let head = _RestoreLedger(b, 1, first, None) as _LedgerState
    let prepared = head.prepare(1, second) as _LedgerState
    h.assert_true(_LedgerRecovery(head, b, 1, None) is _LedgerStale)
    h.assert_true(_LedgerRecovery(prepared, b, 1, second) is _LedgerStale)
    let later = head.reconnect(b, 2) as _LedgerState
    let current = _LedgerFixture.second(b, 2)
    let pending = later.prepare(2, current) as _LedgerState
    h.assert_true(_LedgerRecovery(pending, b, 2, first) is _LedgerStale)
    h.assert_true(_LedgerRecovery(later, b, 2, current) is _LedgerStale)
    h.assert_true(later.abort(2, second) is _LedgerConflict)
    let third = later.reconnect(b, 3) as _LedgerState
    h.assert_true(_LedgerRecovery(third, b, 2, first) is _LedgerStale)
    let changed =
      _LedgerReceipt(b, 1, 1, 0, first.previous, 10, 3, first.digest)
    let waiting = prepared.reconnect(b, 3) as _LedgerState
    h.assert_true(_LedgerRecovery(waiting, b, 3, None) is _LedgerDiverged)
    h.assert_true(_LedgerRecovery(third, b, 3, changed) is _LedgerDiverged)
    h.assert_true(_LedgerRecovery(waiting, b, 3, changed) is _LedgerDiverged)
    let invalid = _LedgerFixture.second(b where pos = 9)
    h.assert_true(_LedgerRecovery(later, b, 2, invalid) is _LedgerInvalid)
    let early =
      _RestoreLedger(b, 3, None, _LedgerPrepared(first)) as _LedgerState
    h.assert_true(_LedgerRecovery(early, b, 3, second) is _LedgerDiverged)

    let gen =
      recover val
        let cp =
          pt.Generators.frequency[U64](
            [ (3, pt.Generators.u64(2, 100))
              (1, pt.Generators.unit[U64](U64.max_value() - 16)) ])
        let epoch =
          pt.Generators.frequency[U64](
            [ (3, pt.Generators.u64(1, 10))
              (1, pt.Generators.unit[U64](U64.max_value() - 4)) ])
        pt.Generators.zip3[U64, U64, U64](cp, epoch, pt.Generators.u64(0, 14))
      end
    h.for_all[(U64, U64, U64)](gen)(
      {(data, check)(b) =>
        (let cp, let epoch, let gap) = data
        let pos = cp + gap
        let prev = _LedgerFixture.bytes(3)
        let digest = _LedgerFixture.bytes(4)
        let base = _LedgerReceipt(b, 1, cp, cp - 1, prev, pos, gap, digest)
        let receipt =
          _LedgerReceipt(b, epoch, cp + 1, pos, digest, pos + 1, gap, prev)
        try _CheckRecovery(check, base, receipt, epoch + 2)?
        else check.fail("could not apply recovery decision")
        end
      })?

primitive \nodoc\ _CheckRecovery
  fun apply(
    h: (pt.TestHelper | pt.PropertyHelper),
    head: (_LedgerReceipt | None),
    next: _LedgerReceipt,
    epoch: U64)
    ?
  =>
    let b = next.binding
    let old =
      match head
      | let prior: _LedgerReceipt => _LedgerFixture.copy(prior)?
      end
    let decision = _LedgerFixture.copy(next)?
    let owner = decision.binding
    let state = _RestoreLedger(b, epoch, head, None) as _LedgerState
    h.assert_true(_LedgerRecovery(state, owner, epoch, old) is _LedgerReady)
    h.assert_true(_LedgerRecovery(state, b, epoch, next) is _LedgerDiverged)
    let ahead = _RestoreLedger(b, epoch, next, None) as _LedgerState
    h.assert_true(_LedgerRecovery(ahead, b, epoch, head) is _LedgerDiverged)
    let prepared =
      _RestoreLedger(b, epoch, head, _LedgerPrepared(next)) as _LedgerState
    let mismatch =
      _LedgerReceipt(
        b,
        next.epoch,
        next.cp_id,
        next.base,
        next.previous,
        next.position,
        next.count + 1,
        next.digest)
    let again = prepared.reconnect(b, epoch + 1) as _LedgerState
    for s in [prepared; again].values() do
      let e = s.fence
      h.assert_true(_LedgerRecovery(s, b, e, mismatch) is _LedgerDiverged)
      let commit = _LedgerRecovery(s, owner, e, decision) as _LedgerCommit
      let abort = _LedgerRecovery(s, owner, e, old) as _LedgerAbort
      _LedgerFixture.check(h, next, commit.receipt)
      _LedgerFixture.check(h, next, abort.receipt)
      let rolled = s.commit(e, commit.receipt) as _LedgerState
      let discarded = s.abort(e, abort.receipt) as _LedgerState
      _LedgerFixture.check(h, next, rolled.head as _LedgerReceipt)
      h.assert_true(rolled.next is None)
      h.assert_true(discarded.head is head)
      h.assert_true(_LedgerRecovery(discarded, b, e, next) is _LedgerDiverged)
      let success = rolled.reconnect(b, e + 1) as _LedgerState
      let restored =
        _RestoreLedger(b, e, discarded.head, discarded.next) as _LedgerState
      _LedgerFixture.check(h, next, (restored.next as _LedgerAborted).receipt)
      let rollback = restored.reconnect(b, e + 1) as _LedgerState
      h.assert_true(rollback.abort(e + 1, decision) is rollback)
      h.assert_true(rollback.commit(e + 1, decision) is _LedgerConflict)
      h.assert_true(
        _LedgerRecovery(success, owner, e + 1, decision) is _LedgerReady)
      h.assert_true(
        _LedgerRecovery(rollback, owner, e + 1, old) is _LedgerReady)
    end

primitive \nodoc\ _CheckInterval
  fun added(
    h: (pt.TestHelper | pt.PropertyHelper),
    result: (USize, (_LedgerIntervalError | None)),
    bytes: USize)
  =>
    h.assert_true(result._2 is None)
    h.assert_eq[USize](bytes, result._1)

  fun sealed(
    h: (pt.TestHelper | pt.PropertyHelper),
    interval: _LedgerInterval,
    position: U64,
    count: U64)
  =>
    match interval.finish(position)
    | (let pos: U64, let total: U64) =>
      h.assert_eq[U64](position, pos)
      h.assert_eq[U64](count, total)
    else h.fail("interval did not seal")
    end
    closed(h, interval)

  fun closed(
    h: (pt.TestHelper | pt.PropertyHelper),
    interval: _LedgerInterval)
  =>
    h.assert_true(interval.add(1, 1, 1, [])._2 is _LedgerClosed)
    h.assert_true(interval.finish(U64.max_value()) is _LedgerClosed)

class \nodoc\ iso _TestLedgerOrder is pt.UnitTest
  fun name(): String => "ledger/order"

  fun apply(h: pt.TestHelper) ? =>
    let max = U64.max_value()
    let last = _LedgerInterval(max - 1, 28)
    _CheckInterval.added(h, last.add(1, max, 1, []), 0)
    _CheckInterval.sealed(h, last, max, 1)
    let empty = _LedgerInterval(4, 0)
    h.assert_true(empty.finish(3) is _LedgerOrder)
    _CheckInterval.closed(h, empty)
    let early = _LedgerInterval(1, 100)
    _CheckInterval.added(h, early.add(1, 3, 1, []), 0)
    h.assert_true(early.finish(2) is _LedgerOrder)
    _CheckInterval.closed(h, early)

    for invalid in
      [ as (U64, U64, U64):
        (0, 5, 1); (2, 5, 1); (1, 4, 1); (1, 3, 1); (1, 5, 0); (1, 5, 2)]
        .values()
    do
      let cursor = _LedgerInterval(4, 100)
      (let seq, let frame, let ordinal) = invalid
      h.assert_true(cursor.add(seq, frame, ordinal, [])._2 is _LedgerOrder)
      _CheckInterval.closed(h, cursor)
    end
    for invalid in
      [ as (U64, U64, U64):
        (1, 6, 2); (3, 6, 2); (2, 5, 1); (2, 6, 1); (2, 6, 3); (2, 7, 2)]
        .values()
    do
      let cursor = _LedgerInterval(4, 100)
      _CheckInterval.added(h, cursor.add(1, 6, 1, []), 0)
      (let seq, let frame, let ordinal) = invalid
      h.assert_true(cursor.add(seq, frame, ordinal, [])._2 is _LedgerOrder)
      _CheckInterval.closed(h, cursor)
    end

    h.for_all[U16](recover pt.Generators.u16() end)(
      {(bits, check) =>
        let cursor = _LedgerInterval(10, 1_000)
        var total: U64 = 0
        var i: U16 = 0
        while i < 16 do
          let frame = 11 + (i.u64() / 2)
          let copies = ((bits >> i) and 3).u64()
          var ordinal: U64 = 1
          while ordinal <= copies do
            total = total + 1
            let added = cursor.add(total, frame, ordinal, [])
            _CheckInterval.added(check, added, 0)
            ordinal = ordinal + 1
          end
          i = i + 2
        end
        _CheckInterval.added(check, cursor.add(total + 1, 20, 1, ["x"]), 1)
        _CheckInterval.added(check, cursor.add(total + 2, 20, 2, ["x"]), 1)
        _CheckInterval.sealed(check, cursor, 21, total + 2)
        let earlier = _LedgerInterval(10, 100)
        let start = 12 + (bits.u64() % 7)
        _CheckInterval.added(check, earlier.add(1, start, 1, []), 0)
        check.assert_true(earlier.add(2, start - 1, 1, [])._2 is _LedgerOrder)
        _CheckInterval.closed(check, earlier)
      })?

class \nodoc\ iso _TestLedgerLimits is pt.UnitTest
  fun name(): String => "ledger/limits"

  fun apply(h: pt.TestHelper) =>
    _CheckInterval.sealed(h, _LedgerInterval(0, 0), 1, 0)
    let none: Array[ByteSeq] val = []
    let blanks: Array[ByteSeq] val = [""; ""]
    for encoding in [none; blanks].values() do
      let small = _LedgerInterval(0, 27)
      h.assert_true(small.add(1, 1, 1, encoding)._2 is _LedgerQuota)
      _CheckInterval.closed(h, small)
      let exact = _LedgerInterval(0, 28)
      _CheckInterval.added(h, exact.add(1, 1, 1, encoding), 0)
      _CheckInterval.sealed(h, exact, 1, 1)
    end
    let many: Array[ByteSeq] val = recover val Array[ByteSeq].init("", 64) end
    let extra: Array[ByteSeq] val = recover val Array[ByteSeq].init("", 65) end
    let limit = _LedgerInterval(0, 200)
    _CheckInterval.added(h, limit.add(1, 1, 1, many), 0)
    h.assert_true(limit.add(2, 1, 2, extra)._2 is _MeasureTooManyBuffers)
    _CheckInterval.closed(h, limit)
    let body: String = "a".repeat_str(1_048_575)
    let big = _LedgerInterval(0, U64.max_value())
    h.assert_true(big.add(1, 1, 1, [body; "ab"])._2 is _MeasureRecordTooLarge)
    _CheckInterval.closed(h, big)
    let full = _LedgerInterval(0, 1_048_632)
    _CheckInterval.added(h, full.add(1, 1, 1, [body; "b"]), 1_048_576)
    _CheckInterval.added(h, full.add(2, 1, 2, []), 0)
    _CheckInterval.sealed(h, full, 1, 2)
    let short = _LedgerInterval(0, 1_048_631)
    _CheckInterval.added(h, short.add(1, 1, 1, [body; "b"]), 1_048_576)
    h.assert_true(short.add(2, 1, 2, [])._2 is _LedgerQuota)
    _CheckInterval.closed(h, short)
