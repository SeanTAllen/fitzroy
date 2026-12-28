use pt = "pony_test"

class \nodoc\ iso _TestClientFraming is pt.UnitTest
  fun name(): String => "ledger/client/framing"

  fun apply(h: pt.TestHelper) ? =>
    _widest(h)?
    let over = _TestClientFixture(h)?
    over.t.connected()
    over.feed(_WideRecovery.prefix(_ReceiverProtocol.reply() + 1))
    over.failed("invalid frame")?
    for bytes in
      [ _WideRecovery.prefix(0); _Join([_WideRecovery.prefix(1); "x"]) ]
        .values()
    do
      let bad = _TestClientFixture(h)?
      bad.t.connected()
      bad.feed(bytes)
      let err = bad.result()? as _OutputFailure
      h.assert_eq[String]("hello", err.operation)
      h.assert_true(err.cause is _LedgerInvalid)
      bad.retired()?
    end
    for phase in ["new"; "refused"; "early"; "idle"; "confirm"; "closing"]
      .values()
    do
      _unexpected(h, phase)?
    end
    for op in ["hello"; "resolve"; "data"; "prepare"; "commit"; "end"]
      .values()
    do
      _suffix(h, op, true)?
      _suffix(h, op, false)?
    end

  fun _widest(h: pt.TestHelper) ? =>
    let max = U64.max_value()
    let b = _SegmentFixture.binding()?
    let head = _LedgerFixture.first(b, max - 2)
    let next = _LedgerFixture.second(b, max - 1 where pos = max)
    let w = _WideRecovery
    let report = w.report(max, w.receipt(head), 1, w.receipt(next))
    h.assert_eq[USize](_ReceiverProtocol.reply(), report.size())
    let d = _WorkerDecision.checkpoint(b, max, next)
    let c = _TestClientFixture(h, max, d)?
    try
      c.t.connected()
      c.feed(w.prefix(report.size()))
      c.feed(report)
      let saved = _Join(c.port.sent(1)?)
      let r = c.wire.decision(saved.trim(4))?
      _LedgerFixture.check(h, next, r.receipt as _LedgerReceipt)
      c.reply(c.wire.ready(c.state(next)?)?)
      let ready = c.port.turns(0)?.event as _OutputReady
      h.assert_false(ready.can_advance())
      h.assert_eq[U64](max, ready.position())
      c.idle()
    else error
    then c.t.dispose()
    end

  fun _unexpected(h: pt.TestHelper, phase: String) ? =>
    let c = _TestClientFixture(h)?
    match phase
    | "new" => None
    | "refused" =>
      c.port.mode = "refuse"
      c.t.connected()
    | "early" =>
      c.port.mode = "delay"
      c.t.connected()
      c.reply(c.wire.state(c.state()?, 61)?)
    | "idle" => c.ready()?
    | "confirm" =>
      let turn = c.ready()?
      c.t.finish(turn, 0)
      c.port.mode = "delay"
      c.reply(c.live.drained(c.state()?)?)
      h.assert_eq[USize](0, c.port.closes)
    | "closing" => c.drain()?
    else error
    end
    let n = c.port.turns.size()
    let calls = c.port.attempts.size()
    c.feed([0])
    c.failed("unexpected message")?
    h.assert_eq[USize](n, c.port.turns.size())
    h.assert_eq[USize](calls, c.port.attempts.size())

  fun _suffix(h: pt.TestHelper, op: String, partial: Bool) ? =>
    let c = _TestClientFixture(h)?
    try
      let valid = _ClientAwait(c, op)?
      let calls = c.port.attempts.size()
      let n = c.port.turns.size()
      let extra: _Bytes = if partial then [0] else valid end
      c.feed(_Join([valid; extra]))
      c.failed("unexpected message")?
      h.assert_eq[USize](calls, c.port.attempts.size())
      h.assert_eq[USize](n, c.port.turns.size())
      h.assert_eq[USize](0, c.port.closes)
    else error
    then c.t.dispose()
    end
