use pt = "pony_test"

class \nodoc\ iso _TestSessionDrain is pt.UnitTest
  fun name(): String => "ledger/session/drain"

  fun apply(h: pt.TestHelper) ? =>
    let max = U64.max_value()
    let b = _SegmentFixture.binding()?
    let end' = _LedgerFixture.second(b, max - 1, max, max - 1 where pos = max)
    h.assert_true(_SameHead(end', _LedgerFixture.copy(end')?))
    h.assert_false(_SameHead(end', _SessionCases.changed(end')?))
    for mode in ["genesis"; "current"; "recovered"; "exhausted"].values() do
      _drain(h, mode, "ok")?
      _drain(h, mode, "end")?
      _drain(h, mode, "confirm")?
      if mode != "genesis" then
        _drain(h, mode, "early")?
        _drain(h, mode, "late")?
        _drain(h, mode, "different")?
      end
    end

  fun _drain(h: pt.TestHelper, mode: String, op: String) ? =>
    let s = _History(_ReceiverFixture.root(h)?)?
    let max = U64.max_value()
    let exhausted = mode == "exhausted"
    let recovered = (mode == "recovered") or exhausted
    let epoch: U64 = if exhausted then max elseif recovered then 101 else 3 end
    if recovered then
      s.add(1, 1, if exhausted then max else 2 end, ["x".array()])?
      s.publish(1)?
    end
    let c = _TestSessionFixture(h, s, epoch)?
    let old = s.head(s.intervals.size())?
    c.hello(old)?
    c.resolve(old)?
    if mode == "current" then
      let r = _SessionCases.receipt(s)?
      _SessionCases.write(c, r)?
      c.prepare(r)?
      c.commit(r)?
    end
    let head = s.head(s.intervals.size())?
    if op == "ok" then c.drain(head)?
    else
      let bad =
        match head
        | None => _LedgerFixture.first(s.binding)
        | let _: _LedgerReceipt if op == "different" =>
          _LedgerFixture.second(s.binding)
        | let r: _LedgerReceipt if (op == "end") or (op == "confirm") =>
          _SessionCases.changed(r)?
        end
      let state = c.state(bad)?
      let msg =
        if (op == "end") or (op == "early") then
          c.reject(c.live.finish(state)?, _LedgerConflict)?
        else
          c.finish(head)?
          c.reject(c.live.confirm(state)?, _LedgerConflict)?
        end
      let local = if head is None then "genesis" else "checkpoint 1" end
      let remote =
        if bad is None then "genesis"
        elseif op == "different" then "checkpoint 2"
        else "checkpoint 1"
        end
      h.assert_true(msg.contains("receiver " + local), msg)
      h.assert_true(msg.contains("worker " + remote), msg)
      c.retired()?
    end
    _Resolution.check(h, s, epoch, s.intervals.size(), None)?
