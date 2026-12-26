use pt = "pony_test"

primitive \nodoc\ _SessionCases
  fun receipt(s: _History): _LedgerReceipt ? =>
    let records: Array[_Bytes] val = ["".array(); "abc".array()]
    let r = _Live.seal(s.binding, 3, None, 2, 4, records)?
    _Live.expect(s, 2, r, records)
    r

  fun write(c: _TestSessionFixture, r: _LedgerReceipt) ? =>
    let k = _Live.request(r)
    c.data(k, 1, 2, 1, [])?
    c.data(k, 2, 2, 2, ["a"; "bc"])?

  fun changed(r: _LedgerReceipt): _LedgerReceipt ? =>
    let digest: _Bytes = _Join([[as U8: r.digest(0)? xor 1]; r.digest.trim(1)])
    _LedgerReceipt(
      r.binding,
      r.epoch,
      r.cp_id,
      r.base,
      r.previous,
      r.position,
      r.count,
      digest)

class \nodoc\ iso _TestSessionPhases is pt.UnitTest
  fun name(): String => "ledger/session/phases"

  fun apply(h: pt.TestHelper) ? =>
    for op in
      [ "repeat"; "digest"; "prepare"; "commit"; "published"; "writing"
        "prepared"; "genesis"; "earlier"; "late" ].values()
    do
      _retries(h, op)?
    end
    for phase in ["ready"; "writing"; "prepared"; "confirm"].values() do
      _order(h, phase, "malformed")?
      if phase != "confirm" then _order(h, phase, "confirm")? end
      if phase != "ready" then _order(h, phase, "end")? end
      if (phase == "prepared") or (phase == "confirm") then
        _order(h, phase, "data")?
      end
      if phase == "confirm" then
        _order(h, phase, "prepare")?
        _order(h, phase, "commit")?
      end
    end

  fun _retries(h: pt.TestHelper, op: String) ? =>
    let s = _History(_ReceiverFixture.root(h)?)?
    let c = _TestSessionFixture(h, s)?
    c.start()?
    let f = _SessionCases
    let r = f.receipt(s)?
    let wrong = f.changed(r)?
    let k = _Live.request(r)
    let commit = c.live.commit(_Live.decision(r)?)?
    if op == "genesis" then
      c.reject(commit, _LedgerConflict)?
      c.retired()?
      _Resolution.check(h, s, 3, 0, None)?
      return
    end
    f.write(c, r)?
    if op == "digest" then
      c.reject(c.live.prepare(k, wrong)?, _LedgerMismatch)?
      h.assert_false(c.io.tried("prepare-create"))
      c.retired()?
      _Resolution.check(h, s, 3, 0, None)?
      return
    end

    c.prepare(r)?
    let pending = _LedgerPrepared(r)
    if op == "prepare" then
      c.reject(c.live.prepare(k, wrong)?, _LedgerConflict)?
    elseif op == "commit" then
      c.reject(c.live.commit(_Live.decision(wrong)?)?, _LedgerConflict)?
    elseif op == "earlier" then
      let old = _LedgerFixture.first(s.binding, 2)
      let raw = _WideRecovery.receipt(old)
      let header: _Bytes = [0; 0; 0; 129; 0x95; 1; 42; 3; 1]
      c.reject([header; raw], _LedgerInvalid)?
    else
      c.prepare(_LedgerFixture.copy(r)?, true)?
      c.commit(r)?
      match op
      | "late" =>
        c.reject(c.live.prepare(k, r)?, _LedgerConflict)?
        h.assert_false(c.io.tried("attempt-create"))
      | "published" =>
        c.reject(c.live.commit(_Live.decision(wrong)?)?, _LedgerConflict)?
      | "repeat" =>
        c.commit(r, true)?
        c.drain(r)?
        return
      else
        let next = _Live.seal(s.binding, 3, r, 6, 7, ["x".array()])?
        c.data(_Live.request(next), 1, 6, 1, ["x"])?
        if op == "writing" then
          let msg = c.reject(commit, _LedgerInvalid)?
          h.assert_true(msg.contains("commit"), msg)
          h.assert_true(msg.contains("checkpoint 1"), msg)
        else
          c.prepare(next)?
          c.reject(commit, _LedgerConflict)?
          c.retired()?
          _Resolution.check(h, s, 3, 1, _LedgerPrepared(next), _AtAttempt)?
          return
        end
      end
      c.retired()?
      _Resolution.check(h, s, 3, 1, None)?
      return
    end
    h.assert_false(c.io.tried("promotion-stat"))
    c.retired()?
    _Resolution.check(h, s, 3, 0, pending, _AtAttempt)?

  fun _order(h: pt.TestHelper, phase: String, op: String) ? =>
    let s = _History(_ReceiverFixture.root(h)?)?
    let c = _TestSessionFixture(h, s)?
    let r = _SessionCases.receipt(s)?
    let k = _Live.request(r)
    c.start()?
    match phase
    | "writing" => c.data(k, 1, 2, 1, [])?
    | "prepared" =>
      _SessionCases.write(c, r)?
      c.prepare(r)?
    | "confirm" => c.finish(None)?
    end
    let chunks: Array[ByteSeq] val =
      match op
      | "end" => c.live.finish(c.state(None)?)?
      | "confirm" => c.live.confirm(c.state(None)?)?
      | "data" => c.live.data(k, 1, 2, 1, [])?
      | "prepare" => c.live.prepare(k, r)?
      | "commit" => c.live.commit(_Live.decision(r)?)?
      else ["0000bad"]
      end
    c.reject(chunks, _LedgerInvalid)?
    h.assert_false(c.io.tried("attempt-record"))
    h.assert_false(c.io.tried("attempt-trailer"))
    h.assert_false(c.io.tried("promote"))
    c.retired()?
    if phase == "prepared" then
      _Resolution.check(h, s, 3, 0, _LedgerPrepared(r), _AtAttempt)?
    else _Resolution.check(h, s, 3, 0, None)?
    end
