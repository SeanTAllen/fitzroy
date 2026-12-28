use pt = "pony_test"

class \nodoc\ iso _TestReconciliationGates is pt.UnitTest
  fun name(): String => "committed/coord/reconcile/gates"

  fun apply(h: pt.TestHelper) ? =>
    let f = _TestReconciliationFixture(h, "roll")?
    let trace = _LedgerTrace
    (let a, let b) = f.activate(8, trace)?
    let w = a.authorize() as _WaitingConnector
    let p = w.message.proposal
    let stale_msg = _RecoverMsg(_TestWorkerFixture.id(), 8, _ActionFresh)
    let stale = _PairProposal(p.wire, stale_msg)
    trace.calls.clear()
    b.reconcile(_PairAuthorization(stale)) as String
    b.reconcile(w.message) as String
    h.assert_eq[USize](0, trace.calls.size())
    f.files(false, false)?
    _TestEpoch.disk(h, f.c, 8, 8)?
    _TestEpoch.disk(h, f.l, 8, 0, false)?
    w.accept(_PairReconciled(stale)) as String
    w.accept(_PairReconciled(p)) as String
    f.locks(8, false)?
    _TestReconcileRun(f, 9, true)?
    for problem in
      [ "credit"; "live"; "copy"; "binding"; "session"; "next"; "head"
        "cancel"; "dispose" ].values()
    do
      try _wrong(h, problem)?
      else h.fail("unexpected result for " + problem)
      end
    end

  fun _wrong(h: pt.TestHelper, problem: String) ? =>
    let f = _TestReconciliationFixture(h, "discard")?
    (let a, let b) = f.activate(8)?
    let w = a.authorize() as _WaitingConnector
    let p = w.message.proposal
    let copy = _PairProposal(p.wire, p.recover_msg)
    let l = b.reconcile(_PairAuthorization(copy)) as _ReconcilingListener
    let d = l.decision
    let r = d.receipt as _LedgerReceipt
    let next = _LedgerPrepared(d.discard as _LedgerReceipt)
    let binding = d.binding
    let state = _LedgerState._create(binding, 8, r, None)
    let good = _OutputReady(state, 88, d)
    let event: _OutputProgress =
      match problem
      | "credit" => _OutputCredited
      | "live" => _OutputReady(state, 88)
      | "copy" =>
        let other = _WorkerDecision.checkpoint(binding, 8, r, d.discard)
        _OutputReady(state, 88, other)
      | "binding" =>
        let diff = _Resolution.other(binding)?
        _OutputReady(_LedgerState._create(diff, 8, r, None), 88, d)
      | "session" =>
        _OutputReady(_LedgerState._create(binding, 9, r, None), 88, d)
      | "next" =>
        _OutputReady(_LedgerState._create(binding, 8, r, next), 88, d)
      | "head" =>
        let alt = _LedgerReceipt(binding, 6, 1, 0, r.previous, 1, 1, r.digest)
        _OutputReady(_LedgerState._create(binding, 8, alt, None), 88, d)
      | "cancel" =>
        l.stop()
        good
      | "dispose" =>
        l.dispose()
        good
      else error
      end
    l.output(_OutputTurn(event)) as String
    l.output(_OutputTurn(good)) as String
    if problem != "dispose" then f.locks(8, true)? end
    f.files(false, false)?
    w.dispose()
    l.dispose()
    f.locks(8, false)?
