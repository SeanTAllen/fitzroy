use pt = "pony_test"

class \nodoc\ iso _TestReconciliationActions is pt.UnitTest
  fun name(): String => "committed/coord/reconcile/actions"

  fun apply(h: pt.TestHelper) =>
    for mode in
      [ "fresh"; "only"; "abort"; "roll"; "replace"; "restore"
        "discard" ].values()
    do
      try
        let f = _TestReconciliationFixture(h, mode)?
        _TestReconcileRun(f, 8, true)?
        _TestReconcileRun(f, 9, false where resolved = true)?
      else h.fail("recovery failed for " + mode)
      end
    end
    try
      let last = U64.max_value()
      _TestReconcileRun(
        _TestReconciliationFixture(h, "roll", false, last - 1)?,
        last,
        true where advance = false)?
      let endp = _TestReconciliationFixture(h, "restore" where position = last)?
      _TestReconcileRun(endp, 8, true where advance = false)?
    else h.fail("exhaustion")
    end

primitive \nodoc\ _TestReconcileRun
  fun apply(
    f: _TestReconciliationFixture,
    epoch: U64,
    first: Bool,
    advance: Bool = true,
    resolved: Bool = false)
    ?
  =>
    let h = f.h
    let trace = _LedgerTrace
    (let a, let b) = f.activate(epoch, trace)?
    let w = a.authorize() as _WaitingConnector
    trace.calls.clear()
    let auth =
      if first then w.message
      else _PairAuthorization(_copy(w.message.proposal))
      end
    let l = b.reconcile(auth) as _ReconcilingListener
    a.dispose()
    b.dispose()
    a.authorize() as String
    b.reconcile(w.message) as String
    f.locks(epoch, true)?
    if first and f.roll then
      h.assert_array_eq[String](
        ["recover-promote"; "recover-promoted"],
        trace.calls)
    else h.assert_eq[USize](0, trace.calls.size())
    end
    trace.calls.clear()
    f.files(f.roll, not first)?
    let peer = _TestOutputPair(h, f.store, epoch, 23)?
    let d = l.decision
    h.assert_eq[U64](epoch, d.session)
    h.assert_true(f.store.binding.matches(d.binding))
    peer.peer.same(f.selected, d.receipt)
    let discard = first and (not f.roll) and (f.prepared isnt None)
    peer.peer.same(if discard then f.extra end, d.discard)
    let ok =
      try
        let hello = peer.send(peer.peer.worker.start(d))? as _ReceiverOffer
        let resolve = peer.peer.respond(hello.chunks, true)?
        let response = peer.send(resolve)? as _ReceiverOffer
        f.files(f.roll, not first)?
        let ready = peer.peer.respond(response.chunks)? as _OutputReady
        h.assert_true(ready.state.next is None)
        h.assert_eq[U64](23, ready.quota)
        let turn = _OutputTurn(ready)
        let active = l.output(turn) as _ReconciledListener
        if discard then
          h.assert_array_eq[String](
            ["recover-discard"; "recover-discarded"],
            trace.calls)
        else h.assert_eq[USize](0, trace.calls.size())
        end
        f.files(f.roll, true)?
        h.assert_is[_OutputTurn](turn, active.turn)
        h.assert_is[_OutputReady](ready, active.ready)
        h.assert_eq[Bool](advance, active.ready.can_advance())
        h.assert_is[_RestoredListener](b, active.restored)
        l.output(turn) as String
        l.dispose()
        let reply =
          if first then active.reply
          else _PairReconciled(_copy(active.reply.proposal))
          end
        let source = w.accept(reply) as _ReconciledConnector
        h.assert_is[_RestoredConnector](a, source.restored)
        w.accept(active.reply) as String
        w.dispose()
        f.locks(epoch, true)?
        let commit = f.roll and (not resolved)
        let abort = (f.extra isnt None) and (not resolved)
        let heads: USize = if commit then 1 else 0 end
        h.assert_eq[USize](heads, peer.count("head-publish"))
        let aborts: USize = if abort then 1 else 0 end
        h.assert_eq[USize](aborts, peer.count("abort-publish"))
        let confirm = peer.answer(peer.peer.worker.finish(ready.position()))?
        h.assert_true(peer.send(confirm)? is _ReceiverConfirmed)
        h.assert_true(peer.peer.worker.sent() is _OutputClose)
        (source, active)
      else error
      then peer.dispose()
      end
    (let left, let right) = ok
    (let c, let source_driver) = left.take()?
    (let r, let dest) = right.take()?
    left.dispose()
    right.dispose()
    if try left.take()?; true else false end then error end
    if try right.take()?; true else false end then error end
    f.locks(epoch, true)?
    h.assert_eq[U64](source_driver.completed(), dest.original_frame())
    h.assert_eq[U64](0, dest.completed())
    c.dispose()
    r.dispose()
    f.verify(epoch)?

  fun _copy(p: _PairProposal): _PairProposal =>
    let m = p.recover_msg
    let copy = _RecoverMsg(m.cluster_id.clone(), m.active_epoch, m.action)
    _PairProposal(p.wire.clone(), copy)
