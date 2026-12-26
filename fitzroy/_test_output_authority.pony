use pt = "pony_test"

class \nodoc\ iso _TestOutputAuthority is pt.UnitTest
  fun name(): String => "ledger/output/authority"

  fun apply(h: pt.TestHelper) ? =>
    for cp in [as U64: 1; 2].values() do
      let p = _PendingOutput(h)?
      p.reach("data")?
      let seq: U64 = if cp == 2 then 2 else 1 end
      let k = _LedgerRequest(p.c.b, 5, cp)
      let wrong = p.c.body(p.c.live.credit(k, seq)?)?
      p.c.live.reply(wrong)? as _ReceiverCredit
      let err = p.c.failed(p.c.worker.reply(wrong), "data")?
      h.assert_true(err.cause is _LedgerConflict)
      h.assert_eq[String](
        "output / data / checkpoint 2 / frame 12 / quota 59 / " +
          "CREDIT checkpoint or sequence mismatch",
        err.description())
    end
    let sample = _PendingOutput(h)?
    let r = sample.proof
    let f = _LedgerFixture
    let b = r.binding
    let sum = r.digest
    let prev = f.bytes(99)
    for changed in
      [ f.second(b, 5, 3 where count = 1, digest = sum)
        f.second(b, 5 where base = 9, count = 1, digest = sum)
        f.second(b, 5 where previous = prev, count = 1, digest = sum)
        f.second(b, 5 where pos = 19, count = 1, digest = sum)
        f.second(b, 5 where count = 2, digest = sum)
        f.second(b, 5 where count = 1, digest = f.bytes(99)) ].values()
    do
      h.assert_true(changed.valid())
      h.assert_false(r.matches(changed))
      _reply(h, changed)?
      _refuse(h, _LiveCommit(sample.key, changed), _LedgerConflict)?
    end
    let other = _Resolution.other(b)?
    _refuse(h, _LiveCommit(_LedgerRequest(other, 5, 2), r), _LedgerMismatch)?
    _refuse(h, _LiveCommit(_LedgerRequest(b, 4, 2), r), _LedgerStale)?
    _refuse(h, _LiveCommit(_LedgerRequest(b, 5, 1), r), _LedgerConflict)?
    let old = f.second(b, 4 where count = 1, digest = sum)
    _refuse(h, _LiveCommit(sample.key, old), _LedgerStale)?
    let swapped = f.second(other, 5 where count = 1, digest = sum)
    _refuse(h, _LiveCommit(sample.key, swapped), _LedgerConflict)?

  fun _reply(h: pt.TestHelper, wrong: _LedgerReceipt) ? =>
    for op in ["prepare"; "commit"; "end"].values() do
      let p = _PendingOutput(h)?
      p.reach(op)?
      let c = p.c
      let live = c.live
      let k = _Live.request(wrong)
      let reply =
        match op
        | "prepare" => c.body(live.yes(k, wrong)?)?
        | "commit" => c.body(live.committed(k, wrong)?)?
        else c.body(live.drained(c.state(wrong)?)?)?
        end
      live.reply(reply)?
      p.wrong(op, reply, _LedgerConflict)?
    end

  fun _refuse(h: pt.TestHelper, decision: _LiveCommit, cause: _LedgerError) ? =>
    let p = _PendingOutput(h)?
    let msg = p.reach("prepare")?
    let c = p.c
    h.assert_true(c.worker.sent() is None)
    let vote = c.worker.reply(msg) as _OutputPrepared
    _LedgerFixture.check(h, p.proof, vote.receipt)
    let e = c.failed(c.worker.commit(decision), "commit")?
    h.assert_true(e.cause is cause)
