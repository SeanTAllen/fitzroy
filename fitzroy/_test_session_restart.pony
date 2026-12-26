use pt = "pony_test"

class \nodoc\ iso _TestSessionRestart is pt.UnitTest
  fun name(): String => "ledger/session/restart"

  fun apply(h: pt.TestHelper) ? =>
    _divergence(h)?
    for step in
      ["state"; "credit"; "yes"; "committed"; "drained"; "abort"].values()
    do
      _lost(h, step)?
    end
    for op in
      [ "fence-publish"; "attempt-create"; "attempt-record"; "prepare-publish"
        "promoted"; "head-publish" ].values()
    do
      _publication(h, op)?
    end
    for op in ["abort-publish"; "drop-attempt"; "dropped"].values() do
      _abort(h, op)?
    end

  fun _divergence(h: pt.TestHelper) ? =>
    let s = _History(_ReceiverFixture.root(h)?)?
    let c = _TestSessionFixture(h, s)?
    c.start()?
    let r = _SessionCases.receipt(s)?
    _SessionCases.write(c, r)?
    c.prepare(r)?
    c.sink.dispose()

    let pending = _LedgerPrepared(r)
    let changed = _TestSessionFixture(h, s, 4)?
    changed.hello(None, pending)?
    let claim = changed.decision(_SessionCases.changed(r)?)?
    changed.reject(claim, _LedgerDiverged)?
    changed.io.idle(h)
    changed.retired()?
    _Resolution.check(h, s, 4, 0, pending, _AtAttempt)?

    let exact = _TestSessionFixture(h, s, 5)?
    exact.hello(None, pending)?
    exact.resolve(r)?
    exact.drain(r)?
    _Resolution.check(h, s, 5, 1, None)?

    let missing = _TestSessionFixture(h, s, 6)?
    missing.hello(r)?
    let msg = missing.reject(missing.decision(None)?, _LedgerDiverged)?
    h.assert_true(msg.contains("checkpoint 1"), msg)
    missing.io.idle(h)
    missing.retired()?
    _Resolution.check(h, s, 6, 1, None)?

  fun _lost(h: pt.TestHelper, step: String) ? =>
    let s = _History(_ReceiverFixture.root(h)?)?
    let c = _TestSessionFixture(h, s)?
    let r = _SessionCases.receipt(s)?
    let k = _Live.request(r)
    let committed = (step == "committed") or (step == "drained")
    let pending = (step == "yes") or (step == "abort")
    c.hello()?
    if step != "state" then
      c.resolve()?
      c.data(k, 1, 2, 1, [])?
      if step != "credit" then
        c.data(k, 2, 2, 2, ["abc"])?
        c.prepare(r)?
        if committed then c.commit(r)? end
        if step == "drained" then c.finish(r)? end
      end
    end
    c.sink.dispose()
    c.retired()?
    let old = if committed then r end
    let next = if pending then _LedgerPrepared(r) end
    let at = if pending then _AtAttempt end
    let count: USize = if committed then 1 else 0 end
    _Resolution.check(h, s, 3, count, next, at)?
    let scratch = _ReceiverFixture.path(s.dir, "attempt.3.1")?
    h.assert_eq[Bool](pending or (step == "credit"), scratch.exists())
    let retry = _TestSessionFixture(h, s, 4, 0)?
    retry.hello(old, next)?
    h.assert_eq[Bool](pending, scratch.exists())
    let decision = if committed or (step == "yes") then r end
    retry.resolve(decision)?
    h.assert_false(scratch.exists())
    if not pending then
      retry.io.idle(h)
      retry.drain(decision)?
      _Resolution.check(h, s, 4, count, None)?
      return
    end

    // Lose READY after the receiver has already committed or aborted.
    let abort = step == "abort"
    let op = if abort then "abort-publish" else "head-publish" end
    h.assert_true(retry.io.completed(op))
    retry.sink.dispose()
    retry.retired()?
    let outcome = if abort then _LedgerAborted(r) end
    let visible: USize = if abort then 0 else 1 end
    _Resolution.check(h, s, 4, visible, outcome)?
    let again = _TestSessionFixture(h, s, 5, 0)?
    again.hello(decision, outcome)?
    again.resolve(decision)?
    again.io.idle(h)
    again.drain(decision)?
    _Resolution.check(h, s, 5, visible, outcome)?
    _new_quota(h, s, decision, outcome, visible)?

  fun _new_quota(
    h: pt.TestHelper,
    s: _History,
    head: (_LedgerReceipt | None),
    next: _LedgerNext,
    visible: USize)
    ?
  =>
    let c = _TestSessionFixture(h, s, 6, 0)?
    c.hello(head, next)?
    c.resolve(head)?
    let key = _LedgerRequest(s.binding, 6, visible.u64() + 1)
    c.reject(c.live.data(key, 1, 6, 1, ["x"])?, _LedgerExhausted)?
    c.retired()?
    _Resolution.check(h, s, 6, visible, next)?
    let filtered = _TestSessionFixture(h, s, 7, 0)?
    filtered.hello(head, next)?
    filtered.resolve(head)?
    let r = _Live.seal(s.binding, 7, head, 6, 7, [])?
    filtered.prepare(r)?
    filtered.commit(r)?
    filtered.drain(r)?
    s.receipts.truncate(visible)
    s.intervals.truncate(visible)
    _Live.expect(s, 6, r, [])
    _Resolution.check(h, s, 7, visible + 1, None)?

  fun _publication(h: pt.TestHelper, op: String) ? =>
    let s = _History(_ReceiverFixture.root(h)?)?
    let c = _TestSessionFixture(h, s)?
    let r = _SessionCases.receipt(s)?
    let k = _Live.request(r)
    let chunks =
      match op
      | "fence-publish" => c.worker.hello()?
      | "attempt-create" | "attempt-record" =>
        c.start()?
        c.live.data(k, 1, 2, 1, [])?
      | "prepare-publish" =>
        c.start()?
        _SessionCases.write(c, r)?
        c.live.prepare(k, r)?
      else
        c.start()?
        _SessionCases.write(c, r)?
        c.prepare(r)?
        c.live.commit(_Live.decision(r)?)?
      end
    _fault(h, c, op, chunks)?
    let committed = op == "head-publish"
    let moved = op == "promoted"
    let pending = moved or (op == "prepare-publish")
    let next = if pending then _LedgerPrepared(r) end
    let at = if moved then _Promoted elseif pending then _AtAttempt end
    let count: USize = if committed then 1 else 0 end
    _Resolution.check(h, s, 3, count, next, at)?
    let old = if committed then r end
    let retry = _TestSessionFixture(h, s, 4)?
    retry.hello(old, next)?
    if moved then
      retry.reject(retry.decision(None)?, _LedgerDiverged)?
      h.assert_false(retry.io.tried("abort-create"))
      retry.retired()?
      _Resolution.check(h, s, 4, 0, next, _Promoted)?
      let publish = _TestSessionFixture(h, s, 5)?
      publish.hello(None, next)?
      publish.resolve(r)?
      h.assert_false(publish.io.tried("promote"))
      h.assert_true(publish.io.completed("head-publish"))
      publish.drain(r)?
      _Resolution.check(h, s, 5, 1, None)?
    else
      retry.resolve(old)?
      retry.drain(old)?
      let aborted = if pending then _LedgerAborted(r) end
      _Resolution.check(h, s, 4, count, aborted)?
    end

  fun _abort(h: pt.TestHelper, op: String) ? =>
    let s = _History(_ReceiverFixture.root(h)?)?
    let c = _TestSessionFixture(h, s)?
    let r = _SessionCases.receipt(s)?
    c.start()?
    _SessionCases.write(c, r)?
    c.prepare(r)?
    let prior = op == "drop-attempt"
    let head = if prior then r end
    let cut: USize = if prior then 1 else 0 end
    let attempt =
      if prior then
        c.commit(r)?
        let next = _Live.seal(s.binding, 3, r, 6, 6, [])?
        c.prepare(next)?
        next
      else r
      end
    c.sink.dispose()
    let retry = _TestSessionFixture(h, s, 4)?
    retry.hello(head, _LedgerPrepared(attempt))?
    _fault(h, retry, op, retry.decision(head)?, attempt.cp_id)?
    let name' = _LedgerNames.attempt(3, attempt.cp_id)
    let file = _ReceiverFixture.path(s.dir, name')?
    h.assert_eq[Bool](op != "dropped", file.exists())
    let aborted = _LedgerAborted(attempt)
    _Resolution.check(h, s, 4, cut, aborted)?
    let last = _TestSessionFixture(h, s, 5)?
    last.hello(head, aborted)?
    h.assert_false(file.exists())
    last.resolve(head)?
    last.io.idle(h)
    last.drain(head)?
    _Resolution.check(h, s, 5, cut, aborted)?

  fun _fault(
    h: pt.TestHelper,
    c: _TestSessionFixture,
    op: String,
    chunks: Array[ByteSeq] val,
    cp: U64 = 1)
    ?
  =>
    c.io.arm(op)
    let msg = c.reject(chunks, _ReceiverStorageFailure)?
    h.assert_true(c.io.hit and c.io.tried(op), op)
    h.assert_false(c.io.completed(op), op)
    (let stage, let cause) =
      match op
      | "fence-publish" => ("fence", "directory sync failed")
      | "attempt-create" => ("begin", "create failed")
      | "attempt-record" => ("data", "record failed")
      | "prepare-publish" => ("prepare", "directory sync failed")
      | "promoted" | "head-publish" => ("commit", "directory sync failed")
      | "drop-attempt" => ("reconcile", "remove failed")
      | "abort-publish" | "dropped" => ("reconcile", "directory sync failed")
      else error
      end
    h.assert_true(msg.at("receiver / " + stage + " / "), msg)
    h.assert_true(msg.contains(cause), msg)
    if op == "attempt-create" then
      h.assert_eq[String]("receiver / begin / 1 / create failed", msg)
    elseif op != "fence-publish" then
      h.assert_true(msg.contains("checkpoint " + cp.string()), msg)
    end
    c.retired()?
