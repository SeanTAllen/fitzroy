use pt = "pony_test"

class \nodoc\ iso _TestSessionLimits is pt.UnitTest
  fun name(): String => "ledger/session/limits"

  fun apply(h: pt.TestHelper) ? =>
    h.assert_eq[String](
      "ledger handle closed", _ReceiverProblem.description(_LedgerClosed))
    let b = _LedgerFixture.owner()?
    let end_receipt = _LedgerFixture.second(b where pos = 10)
    let done = _RestoreLedger(b, 1, end_receipt, None) as _LedgerState
    h.assert_eq[String](
      "ledger finalized", _ReceiverProblem.description(_LedgerExhausted, done))
    let max = U64.max_value()
    let r = _LedgerFixture.second(b, 1, max, max - 1 where pos = max)
    let state = _RestoreLedger(b, 1, r, None) as _LedgerState
    let msg = _ReceiverProblem.description(_LedgerExhausted, state)
    h.assert_eq[String]("checkpoint exhausted", msg)
    h.assert_eq[String](
      "counter exhausted", _ReceiverProblem.description(_LedgerExhausted))
    for op in
      [ "gap"; "duplicate"; "back"; "ordinal"; "wrong"; "short"; "quota"
        "checkpoint"; "position"; "session" ].values()
    do
      _limit(h, op)?
    end
    for err in
      [ as _LiveFailure: _SegmentVersion; _SegmentDigestError; _SegmentIOError
        _LedgerClosed; "sync failed" ].values()
    do
      h.assert_true(_ReceiverProblem.reason(err) is _ReceiverStorageFailure)
      h.assert_true(_ReceiverProblem.description(err).size() > 0)
    end
    for err in [_MeasureRecordTooLarge; _MeasureTooManyBuffers].values() do
      h.assert_true(_ReceiverProblem.reason(err) is _LedgerInvalid)
    end

  fun _limit(h: pt.TestHelper, op: String) ? =>
    let s = _History(_ReceiverFixture.root(h)?)?
    let max = U64.max_value()
    if op == "position" then
      s.add(1, 1, max, [])?
      s.publish(1)?
    end
    let epoch: U64 =
      match op
      | "session" => max
      | "position" => 101
      else 3
      end
    let c = _TestSessionFixture(h, s, epoch, 58)?
    let cut = s.intervals.size()
    let head = s.head(cut)?
    c.hello(head)?
    c.resolve(head)?
    let k = _LedgerRequest(s.binding, epoch, cut.u64() + 1)
    let second = _LedgerRequest(s.binding, epoch, 2)
    if op == "checkpoint" then
      c.reject(c.live.data(second, 1, 2, 1, [])?, _LedgerConflict)?
    elseif (op == "session") or (op == "position") then
      let msg = c.reject(c.live.data(k, 1, 2, 1, [])?, _LedgerExhausted)?
      h.assert_true(msg.contains(op + " exhausted"), msg)
    else
      c.data(k, 1, 2, 1, [])?
      _second(h, c, k, second, op)?
    end
    h.assert_false(c.io.completed("attempt-record"), op)
    h.assert_false(c.io.tried("prepare-create"), op)
    c.retired()?
    _Resolution.check(h, s, epoch, cut, None)?

  fun _second(
    h: pt.TestHelper,
    c: _TestSessionFixture,
    k: _LedgerRequest,
    second: _LedgerRequest,
    op: String)
    ?
  =>
    let w = c.live
    match op
    | "gap" => c.reject(w.data(k, 3, 2, 2, [])?, _LedgerInvalid)?
    | "duplicate" => c.reject(w.data(k, 1, 2, 2, [])?, _LedgerInvalid)?
    | "back" => c.reject(w.data(k, 2, 1, 1, [])?, _LedgerInvalid)?
    | "ordinal" => c.reject(w.data(k, 2, 2, 3, [])?, _LedgerInvalid)?
    | "wrong" => c.reject(w.data(second, 2, 2, 2, [])?, _LedgerConflict)?
    | "short" =>
      let earlier = _Live.seal(k.binding, 3, None, 1, 1, ["".array()])?
      c.reject(w.prepare(k, earlier)?, _LedgerInvalid)?
    | "quota" =>
      let packet = w.data(k, 2, 2, 2, ["abc"])?
      let msg = c.reject(packet, _LedgerExhausted)?
      h.assert_true(msg.contains("frame 2"), msg)
      h.assert_true(msg.contains("quota 58"), msg)
      h.assert_true(msg.contains("checkpoint 1"), msg)
    else error
    end
