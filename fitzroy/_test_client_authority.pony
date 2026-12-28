use pt = "pony_test"

class \nodoc\ iso _TestClientAuthority is pt.UnitTest
  fun name(): String => "ledger/client/authority"

  fun apply(h: pt.TestHelper) ? =>
    for op in ["data"; "prepare"; "commit"; "end"].values() do
      for kind in ["foreign"; "copy"; "used"].values() do
        _deny(h, op, kind)?
      end
    end
    _replay(h)?
    _local(h)?
    for early in [true; false].values() do
      _reject(h, early)?
    end

  fun _deny(h: pt.TestHelper, op: String, kind: String) ? =>
    let c = _TestClientFixture(h)?
    let other = _TestClientFixture(h)?
    try
      let turn = _reach(c, op)?
      let foreign = _reach(other, op)?
      let wrong =
        match kind
        | "copy" => _OutputTurn(turn.event)
        | "foreign" => foreign
        else
          _submit(c, op, turn)?
          turn
        end
      let calls = c.port.attempts.size()
      _submit(c, op, wrong)?
      c.failed("unexpected turn")?
      h.assert_eq[USize](calls, c.port.attempts.size())
    else error
    then
      c.t.dispose()
      other.t.dispose()
    end

  fun _reach(c: _TestClientFixture, op: String): _OutputTurn ? =>
    if op == "commit" then
      let reply = _ClientAwait(c, "prepare")?
      c.feed(reply)
      c.port.turns(2)?
    else c.ready()?
    end

  fun _submit(c: _TestClientFixture, op: String, turn: _OutputTurn) ? =>
    match op
    | "data" => c.t.record(turn, 1, [])
    | "prepare" => c.t.prepare(turn, 1, 1)
    | "commit" =>
      let p = turn.event as _OutputPrepared
      c.t.commit(turn, _Live.decision(p.receipt)?)
    | "end" => c.t.finish(turn, 0)
    else error
    end

  fun _replay(h: pt.TestHelper) ? =>
    let c = _TestClientFixture(h)?
    try
      let t = c.t
      let ready = c.ready()?
      t.record(ready, 2, [])
      c.reply(c.live.credit(c.key(), 1)?)
      let prior = c.port.turns(1)?
      t.record(prior, 2, [])
      c.reply(c.live.credit(c.key(), 2)?)
      let next = c.port.turns(2)?
      h.assert_true(next.event is prior.event)
      h.assert_true(next isnt prior)
      t.prepare(prior, 1, 4)
      c.failed("unexpected turn")?
      h.assert_eq[USize](4, c.port.attempts.size())
    else error
    then c.t.dispose()
    end

  fun _local(h: pt.TestHelper) ? =>
    let other = _Resolution.other(_SegmentFixture.binding()?)?
    let start = _TestClientFixture(h, 3, _WorkerDecision.genesis(other, 3))?
    start.t.connected()
    _check(start, "start", _LedgerInvalid, 0)?
    let old = _WorkerDecision.genesis(start.b, 2)
    let stale = _TestClientFixture(h, 3, old)?
    stale.t.connected()
    _check(stale, "start", _LedgerInvalid, 0)?
    let order = _TestClientFixture(h)?
    let turn = order.ready()?
    let r = _LedgerFixture.first(order.b, 3)
    order.t.commit(turn, _Live.decision(r)?)
    _check(order, "commit", _LedgerInvalid, 2)?
    let wrong = _TestClientFixture(h)?
    let vote = _reach(wrong, "commit")?
    wrong.t.commit(vote, _Live.decision(r)?)
    _check(wrong, "commit", _LedgerConflict, 4)?
    let prior = _TestClientFixture(h)?
    let issued = _reach(prior, "commit")?
    let p = issued.event as _OutputPrepared
    let key = _LedgerRequest(prior.b, 2, 1)
    prior.t.commit(issued, _LiveCommit(key, p.receipt))
    _check(prior, "commit", _LedgerStale, 4)?
    let zero = _TestClientFixture(h)?
    let ready = zero.ready(0)?
    zero.t.record(ready, 2, [])
    _check(zero, "data", _LedgerQuota, 2)?
    let excess = _TestClientFixture(h)?
    let send = excess.ready()?
    excess.t.record(send, 2, recover val Array[ByteSeq].init("", 65) end)
    _check(excess, "data", _MeasureTooManyBuffers, 2)?

  fun _check(c: _TestClientFixture, op: String, cause: _OutputCause, n: USize)
    ?
  =>
    let err = c.result()? as _OutputFailure
    c.h.assert_eq[String](op, err.operation)
    c.h.assert_true(err.cause is cause)
    c.h.assert_eq[USize](n, c.port.attempts.size())
    c.retired()?

  fun _reject(h: pt.TestHelper, early: Bool) ? =>
    for cause in [as _ReceiverReason: _LedgerExhausted; _ReceiverStorageFailure]
      .values()
    do
      let c = _TestClientFixture(h)?
      let turn = c.ready()?
      c.port.mode = "delay"
      c.t.record(turn, 2, [])
      if not early then c.t.sent_id(c.port.id) end
      c.reply(c.live.reject(cause))
      let err = c.result()? as _OutputFailure
      h.assert_true((err.cause as _ReceiverReject).reason is cause)
      h.assert_eq[String]("data", err.operation)
      h.assert_eq[U64](1, err.checkpoint as U64)
      h.assert_eq[U64](2, err.frame as U64)
      h.assert_eq[U64](61, err.quota as U64)
      h.assert_eq[USize](1, c.port.aborts)
      h.assert_eq[USize](1, c.port.turns.size())
      c.retired()?
    end
