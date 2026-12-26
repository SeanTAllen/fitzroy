use pt = "pony_test"

class \nodoc\ _PendingOutput
  embed c: _TestOutputFixture
  let proof: _LedgerReceipt
  let key: _LedgerRequest
  let old: _LedgerReceipt

  new create(h: _SnapCheck) ? =>
    c = _TestOutputFixture(h)?
    old = _LedgerFixture.first(c.b)
    proof = _Live.seal(c.b, c.epoch, old, 12, 20, ["x".array()])?
    key = _Live.request(proof)

  fun ref reach(op: String): _Bytes ? =>
    let w = c.worker
    if op == "hello" then
      c.hello(old)?
      return c.body(c.wire.state(c.state(old)?, 59)?)?
    end
    if op == "resolve" then
      c.hello(old)?
      c.resolve(c.state(old)?, old, 59)?
      return c.body(c.wire.ready(c.state(old)?)?)?
    end
    c.start(old)?
    if op == "data" then
      w.record(12, ["x"]) as _OutputOffer
      return c.body(c.live.credit(key, 1)?)?
    end
    c.data(2, 1, 12, 1, ["x"])?
    if op == "prepare" then
      w.prepare(2, 20) as _OutputOffer
      return c.body(c.live.yes(key, proof)?)?
    end
    c.prepare(proof)?
    if op == "commit" then
      w.commit(_Live.decision(proof)?) as _OutputOffer
      return c.body(c.live.committed(key, proof)?)?
    end
    if op != "end" then error end
    c.commit(proof)?
    w.finish(20) as _OutputOffer
    c.body(c.live.drained(c.state(proof)?)?)?

  fun ref wrong(op: String, bytes: _Bytes, cause: _LedgerError) ? =>
    let failure = c.failed(c.worker.reply(bytes), op)?
    c.h.assert_true(failure.cause is cause)

class \nodoc\ iso _TestOutputWait is pt.UnitTest
  fun name(): String => "ledger/output/wait"

  fun apply(h: pt.TestHelper) ? =>
    let ops: Array[String] val =
      ["hello"; "resolve"; "data"; "prepare"; "commit"; "end"]
    for op in ops.values() do
      for step in ["before"; "written"; "answered"].values() do
        let p = _PendingOutput(h)?
        let reply = p.reach(op)?
        let w = p.c.worker
        if step == "written" then h.assert_true(w.sent() is None) end
        if step == "answered" then h.assert_true(w.reply(reply) is None) end
        w.dispose()
        p.c.retired()?
      end
      let duplicate = _PendingOutput(h)?
      let packet = duplicate.reach(op)?
      h.assert_true(duplicate.c.worker.reply(packet) is None)
      duplicate.wrong(op, packet, _LedgerInvalid)?
      _overtake(h, op, true)?
      _overtake(h, op, false)?
      _replay(h, op, true)?
      _replay(h, op, false)?
      _invalid(h, op)?
    end
    let gen =
      recover val
        pt.Generators.zip3[String, U64, U64](
          pt.Generators.one_of[String](ops),
          pt.Generators.u64(),
          pt.Generators.u64(0, 2))
      end
    h.for_all[(String, U64, U64)](gen)(
      {(sample, check) ? =>
        (let op, let order, let cut) = sample
        let p = _PendingOutput(check)?
        p.c.order = order
        let bytes = p.reach(op)?
        let w = p.c.worker
        if cut == 1 then check.assert_true(w.sent() is None) end
        if cut == 2 then check.assert_true(w.reply(bytes) is None) end
        p.c.failed(w.start(p.c.decision(p.old)?), "start")?
      })?
    _unexpected(h)?

  fun _checkpoint(op: String): U64 =>
    if (op == "hello") or (op == "resolve") then 1 else 2 end

  fun _overtake(h: pt.TestHelper, op: String, early: Bool) ? =>
    let p = _PendingOutput(h)?
    let reply = p.reach(op)?
    let w = p.c.worker
    if early then h.assert_true(w.reply(reply) is None)
    else h.assert_true(w.sent() is None)
    end
    let err =
      match op
      | "prepare" => p.c.failed(w.commit(_Live.decision(p.proof)?), "commit")?
      | "commit" => p.c.failed(w.finish(20), "end")?
      | "data" => p.c.failed(w.prepare(2, 20), "prepare")?
      | "end" => p.c.failed(w.finish(20), "end")?
      else p.c.failed(w.record(11, []), "data")?
      end
    h.assert_true(err.cause is _LedgerInvalid)
    let cp = _checkpoint(op)
    h.assert_eq[U64](cp, err.checkpoint as U64)

  fun _replay(h: pt.TestHelper, op: String, early: Bool) ? =>
    let p = _PendingOutput(h)?
    let bytes = p.reach(op)?
    let w = p.c.worker
    let done =
      if early then
        h.assert_true(w.reply(bytes) is None)
        w.sent()
      else
        h.assert_true(w.sent() is None)
        w.reply(bytes)
      end
    match op
    | "resolve" => done as _OutputReady
    | "data" => h.assert_true(done is _OutputCredited)
    | "prepare" => done as _OutputPrepared
    | "commit" => done as _OutputCommitted
    | "hello" | "end" => done as _OutputOffer
    else error
    end
    let expected = if op == "hello" then "resolve" else "reply" end
    let err = p.c.failed(w.reply(bytes), expected)?
    h.assert_true(err.cause is _LedgerInvalid)
    let cp = _checkpoint(op)
    h.assert_eq[U64](cp, err.checkpoint as U64)

  fun _invalid(h: pt.TestHelper, op: String) ? =>
    for reason in
      [ as _ReceiverReason: _LedgerInvalid; _LedgerStale; _LedgerConflict
        _LedgerMismatch; _LedgerExhausted; _ReceiverStorageFailure
        _LedgerDiverged ].values()
    do
      let p = _PendingOutput(h)?
      p.reach(op)?
      let c = p.c
      let msg = c.body(c.wire.reject(reason))?
      let error' = c.failed(c.worker.reply(msg), op)?
      h.assert_true((error'.cause as _ReceiverReject).reason is reason)
      let cp = _checkpoint(op)
      h.assert_eq[U64](cp, error'.checkpoint as U64)
      if op == "data" then
        h.assert_eq[U64](12, error'.frame as U64)
        h.assert_eq[U64](59, error'.quota as U64)
        let lead = "output / data / checkpoint 2 / frame 12 / quota 59 / "
        let prefix = lead + "receiver rejected / "
        match reason
        | _ReceiverStorageFailure =>
          h.assert_eq[String](prefix + "storage failure", error'.description())
        | _LedgerExhausted =>
          h.assert_eq[String](
            prefix + "quota or counter exhausted", error'.description())
        | _LedgerStale =>
          h.assert_eq[String](prefix + "stale epoch", error'.description())
        end
      end
    end
    if (op == "commit") or (op == "prepare") then
      for early in [true; false].values() do
        let p = _PendingOutput(h)?
        p.reach(op)?
        let swapped =
          if op == "commit" then p.c.live.yes(p.key, p.proof)?
          else p.c.live.committed(p.key, p.proof)?
          end
        if not early then h.assert_true(p.c.worker.sent() is None) end
        p.wrong(op, p.c.body(swapped)?, _LedgerInvalid)?
      end
    end
    let bad = _PendingOutput(h)?
    bad.reach(op)?
    bad.wrong(op, [0], _LedgerInvalid)?
    let stale = _PendingOutput(h)?
    stale.reach(op)?
    let wire = _ReceiverWire(stale.c.b, 4)?
    let rejected = stale.c.body(wire.reject(_LedgerInvalid))?
    stale.wrong(op, rejected, _LedgerInvalid)?
    let other = _PendingOutput(h)?
    other.reach(op)?
    let m =
      if op == "resolve" then other.c.wire.state(other.c.state()?, 59)?
      elseif op == "hello" then other.c.wire.ready(other.c.state()?)?
      elseif op == "data" then other.c.live.yes(other.key, other.proof)?
      else other.c.live.credit(other.key, 1)?
      end
    other.wrong(op, other.c.body(m)?, _LedgerInvalid)?

  fun _unexpected(h: pt.TestHelper) ? =>
    for cancel in [true; false].values() do
      let c = _TestOutputFixture(h)?
      c.start()?
      c.worker.finish(0) as _OutputOffer
      let packet = c.live.drained(c.state()?)?
      c.respond(packet)? as _OutputOffer
      if cancel then
        c.worker.dispose()
        c.retired()?
      else
        c.failed(c.worker.reply(c.body(packet)?), "reply")?
      end
    end
    let p = _PendingOutput(h)?
    p.c.worker.sent() as _OutputFailure
    p.c.retired()?
    let before = _PendingOutput(h)?
    let w = before.c.worker
    before.c.failed(w.commit(_Live.decision(before.proof)?), "commit")?
