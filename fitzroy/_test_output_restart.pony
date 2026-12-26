use pt = "pony_test"

class \nodoc\ iso _TestOutputRestart is pt.UnitTest
  fun name(): String => "ledger/output/restart"

  fun apply(h: pt.TestHelper) =>
    for step in
      [ "credit"; "lost"; "early"; "vote"; "decision"; "stale"
        "promoted"; "committed"; "head-publish" ].values()
    do
      try _interrupt(h, step)?
      else h.fail("unexpected result at " + step)
      end
    end

  fun _interrupt(h: pt.TestHelper, step: String) ? =>
    let store = _History(_ReceiverFixture.root(h)?)?
    let a = _TestOutputPair(h, store, 3)?
    var vote: (_LedgerReceipt | None) = None
    var saved: (_LedgerReceipt | None) = None
    let visible = (step == "committed") or (step == "head-publish")
    try
      a.start()?
      a.data(false, step == "credit")?
      a.visible(0)?
      if step != "credit" then
        let msg = a.vote()?
        a.visible(0)?
        match step
        | "lost" => None
        | "early" =>
          let body = a.peer.body(msg.chunks)?
          h.assert_true(a.peer.worker.reply(body) is None)
        else
          let r = a.prepared(msg)?
          vote = r
          if (step != "vote") and (step != "stale") then
            saved = r
            a.visible(0)?
            if step != "decision" then _publish(h, a, r, step)? end
          end
        end
      end
      if visible then a.visible(3)? else a.visible(0)? end
    else error
    then a.dispose()
    end
    let durable = visible or (step == "decision") or (step == "promoted")
    h.assert_eq[Bool](durable, saved isnt None, step)
    match \exhaustive\ saved
    | None => _repeat(h, store, vote, step)?
    | let decision: _LedgerReceipt =>
      if step == "promoted" then _contradict(h, store)? end
      _recover(h, store, decision, visible, step == "promoted")?
    end

  fun _publish(
    h: pt.TestHelper,
    a: _TestOutputPair,
    saved: _LedgerReceipt,
    step: String)
    ?
  =>
    if step != "committed" then a.io.arm(step) end
    let result = a.send(a.peer.worker.commit(_Live.decision(saved)?))?
    if step == "committed" then
      result as _ReceiverOffer
      h.assert_eq[USize](1, a.count("head-publish"))
    else
      h.assert_true(a.io.hit)
      a.reject(result, "commit", _ReceiverStorageFailure)?
      h.assert_eq[USize](0, a.count("head-publish"))
    end
    h.assert_eq[USize](1, a.count("promote"))

  fun _contradict(h: pt.TestHelper, store: _History) ? =>
    // Only the receiver can detect that promotion rules out an abort.
    let b = _TestOutputPair(h, store, 4, 0)?
    try
      let offer = b.resolve(None)?
      b.reject(b.send(offer)?, "resolve", _LedgerDiverged)?
      h.assert_false(b.io.tried("abort-create"))
      b.visible(0)?
    else error
    then b.dispose()
    end

  fun _recover(
    h: pt.TestHelper,
    store: _History,
    decision: _LedgerReceipt,
    visible: Bool,
    moved: Bool)
    ?
  =>
    // Lose READY after the receiver resolves the worker's saved decision.
    let b = _TestOutputPair(h, store, 5, 0)?
    try
      let msg = b.resolve(decision)?
      b.send(msg)? as _ReceiverOffer
      let count: USize = if visible then 0 else 1 end
      h.assert_eq[USize](count, b.count("head-publish"))
      let promote: USize = if visible or moved then 0 else 1 end
      h.assert_eq[USize](promote, b.count("promote"))
      b.visible(3)?
    else error
    then b.dispose()
    end
    let c = _TestOutputPair(h, store, 6, 0)?
    try
      c.start(decision)?
      h.assert_eq[USize](0, c.count("head-publish"))
      h.assert_eq[USize](0, c.count("promote"))
      c.drain()?
      c.visible(3)?
    else error
    then c.dispose()
    end

  fun _repeat(
    h: pt.TestHelper,
    store: _History,
    vote: (_LedgerReceipt | None),
    step: String)
    ?
  =>
    let b = _TestOutputPair(h, store, 4)?
    try
      b.start()?
      let aborts: USize = if step == "credit" then 0 else 1 end
      h.assert_eq[USize](aborts, b.count("abort-publish"))
      b.visible(0)?
      b.data(true)?
      let msg = b.vote()?
      let r = b.prepared(msg)?
      b.visible(0)?
      let w = b.peer.worker
      if step == "stale" then
        let old = _Live.decision(vote as _LedgerReceipt)?
        let e = b.peer.failed(w.commit(old), "commit")?
        h.assert_true(e.cause is _LedgerStale)
        b.visible(0)?
      else
        let offer = w.commit(_Live.decision(r)?)
        let confirmed = b.answer(offer)? as _OutputCommitted
        _LedgerFixture.check(h, r, confirmed.receipt)
        h.assert_eq[USize](1, b.count("head-publish"))
        b.drain()?
        b.visible(4)?
      end
    else error
    then b.dispose()
    end
