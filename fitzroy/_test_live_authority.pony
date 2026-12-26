use pt = "pony_test"

class \nodoc\ iso _TestLiveAuthority is pt.UnitTest
  fun name(): String => "ledger/live/authority"

  fun apply(h: pt.TestHelper) ? =>
    let b = _SegmentFixture.binding()?
    let other = _ReceiverFixture.other()
    let owner = _Resolution.other(b)?
    let wrong =
      [ owner
        _LedgerBinding(other, b.lineage, b.stream, b.schema)?
        _LedgerBinding(b.receiver, b.lineage, "other", b.schema)?
        _LedgerBinding(b.receiver, b.lineage, b.stream, "other")? ]
    let r = _Live.seal(b, 3, None, 2, 4, ["".array(); "abc".array()])?
    let k = _Live.request(r)
    let bad = _LedgerFixture.bytes(19)
    let z = r.previous
    let sum = r.digest
    let changed =
      [ _LedgerReceipt(owner, 3, 1, 0, z, 4, 2, sum)
        _LedgerReceipt(b, 4, 1, 0, z, 4, 2, sum)
        _LedgerReceipt(b, 3, 2, 0, z, 4, 2, sum)
        _LedgerReceipt(b, 3, 1, 1, z, 4, 2, sum)
        _LedgerReceipt(b, 3, 1, 0, bad, 4, 2, sum)
        _LedgerReceipt(b, 3, 1, 0, z, 5, 2, sum)
        _LedgerReceipt(b, 3, 1, 0, z, 4, 1, sum)
        _Live.seal(b, 3, None, 2, 4, ["".array(); "abd".array()])? ]
    for op in
      [ "begin"; "add"; "prepare"; "repeat-prepare"; "commit"; "repeat-commit" ]
        .values()
    do
      for binding in wrong.values() do
        _case(h, op, _LedgerRequest(binding, 3, 1), r, _LedgerMismatch)?
      end
      for session in [as U64: 2; 4].values() do
        _case(h, op, _LedgerRequest(b, session, 1), r, _LedgerStale)?
      end
      for cp in [as U64: 0; 2].values() do
        _case(h, op, _LedgerRequest(b, 3, cp), r, _LedgerConflict)?
      end
      if (op != "begin") and (op != "add") then
        for receipt in changed.values() do _case(h, op, k, receipt)? end
      end
    end
    let f = _LiveCase(_ReceiverFixture.root(h)?)?
    let before = _WriterInventory(f.d)?
    h.assert_true(f.ready.repeat_commit(_LiveCommit(k, r)) is _LedgerConflict)
    f.io.idle(h)
    before.check(h)?
    _Resolution.check(h, f.s, 3, 0, None)?
    let c = _LiveCase(_ReceiverFixture.root(h)?)?
    c.commit()?.dispose()
    let fresh = _Live.ready(c.d, 4, c.r)?
    let old = _LiveCommit(_LedgerRequest(b, 4, 1), c.r)
    h.assert_true(fresh.repeat_commit(old) is _LedgerStale)
    _Resolution.check(h, c.s, 4, 1, None)?

  fun _case(
    h: pt.TestHelper,
    op: String,
    k: _LedgerRequest,
    receipt: _LedgerReceipt,
    expected: (_LedgerError | None) = None)
    ?
  =>
    let f = _LiveCase(_ReceiverFixture.root(h)?)?
    let io = f.io
    let key =
      if k.binding.matches(f.k.binding) then
        _LedgerRequest(f.k.binding, k.session, k.cp_id)
      else k
      end
    let decision = _LiveCommit(key, receipt)
    let handle =
      match op
      | "begin" => f.ready
      | "add" => f.start()?
      | "prepare" => f.write()?
      | "commit" | "repeat-prepare" => f.prepare()?
      | "repeat-commit" => f.commit()?
      else error
      end
    let before = _WriterInventory(f.d)?
    io.reset()
    let result =
      match \exhaustive\ handle
      | let ready: _ReadyLedger =>
        if op == "begin" then ready.begin(key, 59) as _LedgerError
        else ready.repeat_commit(decision) as _LedgerError
        end
      | let w: _WritingLedger =>
        if op == "add" then w.add(key, 1, 2, 1, []) as _LedgerError
        else w.prepare(key, receipt) as _LedgerError
        end
      | let p: _PreparedLedger =>
        if op == "commit" then p.commit(decision) as _LedgerError
        else p.repeat_prepare(key, receipt) as _LedgerError
        end
      end
    match expected
    | let err: _LedgerError =>
      h.assert_is[_LedgerError](err, result, op)
      h.assert_eq[USize](0, io.attempted.size(), op)
    end
    before.check(h)?
    h.assert_true(io.locked and io.closed, op)
    h.assert_eq[USize](if op == "begin" then 0 else 1 end, io.closes, op)
    h.assert_false(io.tried("prepare-clean") or io.tried("promotion-stat"))
    io.reset()
    match \exhaustive\ handle
    | let ready: _ReadyLedger =>
      if op == "begin" then
        h.assert_true(ready.begin(f.k, 59) is _LedgerClosed)
      else
        let retry = _Live.decision(f.r)?
        h.assert_true(ready.repeat_commit(retry) is _LedgerClosed)
      end
    | let w: _WritingLedger =>
      h.assert_true(w.add(f.k, 1, 2, 1, []) is _LedgerClosed)
      h.assert_true(w.prepare(f.k, f.r) is _LedgerClosed)
    | let p: _PreparedLedger =>
      h.assert_true(p.repeat_prepare(f.k, f.r) is _LedgerClosed)
      h.assert_true(p.commit(_Live.decision(f.r)?) is _LedgerClosed)
    end
    io.idle(h)
    before.check(h)?
    match op
    | "commit" | "repeat-prepare" =>
      _Resolution.check(h, f.s, 3, 0, _LedgerPrepared(f.r), _AtAttempt)?
    | "repeat-commit" => _Resolution.check(h, f.s, 3, 1, None)?
    else _Resolution.check(h, f.s, 3, 0, None)?
    end
