use pt = "pony_test"

class \nodoc\ iso _TestReconciliationIO is pt.UnitTest
  fun name(): String => "committed/coord/reconcile/io"

  fun apply(h: pt.TestHelper) ? =>
    for point in ["recover-promote"; "recover-promoted"].values() do
      let f = _TestReconciliationFixture(h, "replace")?
      let trace = _LedgerTrace(point)
      (let a, let b) = f.activate(8, trace)?
      let w = a.authorize() as _WaitingConnector
      b.reconcile(w.message) as String
      h.assert_true(trace.hit)
      b.reconcile(w.message) as String
      w.dispose()
      f.locks(8, false)?
      f.files(point == "recover-promoted", false)?
      _TestReconcileRun(f, 9, point == "recover-promote")?
    end
    for mode in ["abort"; "discard"; "roll"; "replace"].values() do
      for step in ["lost"; "buffered"; "echo"; "discard"; "discarded"].values()
      do
        if ((mode == "roll") or (mode == "replace")) and step.at("discard")
        then
          continue
        end
        try _retry(h, mode, step)?
        else h.fail(mode + " at " + step)
        end
      end
    end
    _refused(h)?
    _missing(h, "replace")?
    _missing(h, "abort")?

  fun _retry(h: pt.TestHelper, mode: String, step: String) ? =>
    let f = _TestReconciliationFixture(h, mode)?
    let trace = _LedgerTrace("recover-" + step)
    (let a, let b) = f.activate(8, trace)?
    let w = a.authorize() as _WaitingConnector
    let l = b.reconcile(w.message) as _ReconcilingListener
    let peer = _TestOutputPair(h, f.store, 8)?
    let worker = peer.peer.worker
    let hello = peer.send(worker.start(l.decision))? as _ReceiverOffer
    let resolve = peer.peer.respond(hello.chunks, true)?
    let reply = peer.send(resolve)? as _ReceiverOffer
    let event = if f.roll then "head-publish" else "abort-publish" end
    h.assert_eq[USize](1, peer.count(event))
    let cleaned = (step == "echo") or (step == "discarded")
    match step
    | "lost" => l.stop()
    | "buffered" =>
      h.assert_true(worker.reply(peer.peer.body(reply.chunks)?) is None)
      l.stop()
      l.output(_OutputTurn(worker.sent() as _OutputReady)) as String
    else
      let ready = peer.peer.respond(reply.chunks)? as _OutputReady
      let turn = _OutputTurn(ready)
      if step == "echo" then
        let active = l.output(turn) as _ReconciledListener
        l.dispose()
        f.locks(8, true)?
        peer.dispose()
        active.dispose()
      else
        l.output(turn) as String
        h.assert_true(trace.hit)
        l.output(turn) as String
      end
    end
    if step != "echo" then
      f.locks(8, true)?
      peer.dispose()
      l.dispose()
    end
    w.dispose()
    f.locks(8, false)?
    f.files(f.roll, cleaned)?
    let next =
      match f.extra
      | let r: _LedgerReceipt => _LedgerAborted(r)
      end
    _Resolution.check(h, f.store, 8, f.count(), next)?
    _TestReconcileRun(
      f,
      9,
      (not f.roll) and (not cleaned)
      where resolved = true)?

  fun _refused(h: pt.TestHelper) ? =>
    let f = _TestReconciliationFixture(h, "abort", true)?
    (let a, let b) = f.activate(8)?
    let w = a.authorize() as _WaitingConnector
    let l = b.reconcile(w.message) as _ReconcilingListener
    let peer = _TestOutputPair(h, f.store, 8)?
    let start = peer.peer.worker.start(l.decision)
    let state = peer.send(start)? as _ReceiverOffer
    let resolve = peer.peer.respond(state.chunks, true)?
    peer.reject(peer.send(resolve)?, "resolve", _LedgerDiverged)?
    h.assert_false(peer.io.tried("abort-create"))
    l.stop()
    f.locks(8, true)?
    f.files(false, false)?
    peer.dispose()
    l.dispose()
    w.dispose()
    f.locks(8, false)?
    let pending = _LedgerPrepared(f.extra as _LedgerReceipt)
    _Resolution.check(h, f.store, 8, 0, pending, _Promoted)?

  fun _missing(h: pt.TestHelper, mode: String) ? =>
    let f = _TestReconciliationFixture(h, mode)?
    (let a, let b) = f.activate(8)?
    let w = a.authorize() as _WaitingConnector
    let path = _TestWorkerFixture.file(f.l.dir, "pair.prepared")?
    if f.roll then
      if not path.remove() then error end
      let err = b.reconcile(w.message) as String
      h.assert_eq[String]("checkpoint / storage / rename failed", err)
      b.reconcile(w.message) as String
      _TestEpoch.disk(h, f.l, 8, 0, false)?
    else
      let l = b.reconcile(w.message) as _ReconcilingListener
      let peer = _TestOutputPair(h, f.store, 8)?
      let start = peer.peer.worker.start(l.decision)
      let hello = peer.send(start)? as _ReceiverOffer
      let resolve = peer.peer.respond(hello.chunks, true)?
      let turn = _OutputTurn(peer.answer(resolve)? as _OutputReady)
      if not path.remove() then error end
      let err = l.output(turn) as String
      let expected = "checkpoint / storage / remove preparation failed"
      h.assert_eq[String](expected, err)
      l.output(turn) as String
      f.locks(8, true)?
      peer.dispose()
      l.dispose()
    end
    _TestEpoch.file(h, f.l, "pair.current", f.current)?
    _TestEpoch.disk(h, f.c, 8, 8)?
    w.dispose()
    f.locks(8, false)?
