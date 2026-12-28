use pt = "pony_test"

class \nodoc\ _TestActivation
  let c: _TestPairDisk
  let l: _TestPairDisk
  let connector: _ConfirmedPair
  let listener: _AdoptedPair

  new create(
    left: _TestPairDisk,
    right: _TestPairDisk,
    a: (_LedgerOps | None) = None,
    b: (_LedgerOps | None) = None)
    ?
  =>
    c = left
    l = right
    let source = left.run(a)? as _VerifiedPairStore
    let dest = right.run(b)? as _VerifiedPairStore
    let summary = dest.summary() as _PairSummary
    let remote = _TestPairWire.reply(summary)? as _PairSummary
    let r = source.reserve(remote) as _ReservedPair
    let proposal = _TestPairWire.request(r.message)? as _PairProposal
    listener = dest.adopt(proposal) as _AdoptedPair
    let ready = _TestPairWire.reply(listener.ready)? as _PairReady
    connector = r.confirm(ready) as _ConfirmedPair

  fun ref dispose() =>
    connector.dispose()
    listener.dispose()

  fun ref activate(
    h: pt.TestHelper,
    epoch: U64,
    receipt: (_LedgerReceipt | None),
    digest: (_Bytes | None))
    : (_RestoredConnector, _RestoredListener) ?
  =>
    let a = connector.activate(1, 1) as _ActivatingPair
    let b = listener.activate(1, 1) as _ActivatingPair
    dispose()
    connector.activate() as String
    listener.activate() as String
    let left = _TestActivate(a)? as _RestoredConnector
    let right = _TestActivate(b)? as _RestoredListener
    a.step() as String
    b.step() as String
    a.dispose() as None
    b.dispose() as None
    _TestEpoch.disk(h, c, epoch, epoch)?
    _TestEpoch.disk(h, l, epoch, 0)?
    h.assert_is[_VerifiedPairStore](connector.saved, left.saved)
    h.assert_is[_VerifiedPairStore](listener.saved, right.saved)
    h.assert_true(left.proposal.matches(connector.message))
    h.assert_true(right.proposal.matches(connector.message))
    h.assert_is[_EpochRecord](connector.installed, left.installed)
    h.assert_is[_EpochRecord](listener.installed, right.installed)
    match \exhaustive\ receipt
    | None =>
      h.assert_true(left.decision is None)
      h.assert_true(right.receipt is None)
    | let prior: _LedgerReceipt =>
      h.assert_true(prior.matches(right.receipt as _LedgerReceipt))
      let d = left.decision as _PairDecision
      h.assert_array_eq[U8](_TestWorkerFixture.id(), d.cluster_id)
      h.assert_eq[U64](epoch, d.active_epoch)
      h.assert_eq[U64](prior.cp_id, d.meta.cp_id)
      h.assert_eq[U64](prior.position, d.meta.position)
      h.assert_eq[U64](prior.epoch, d.meta.commit_epoch)
      h.assert_array_eq[U8](digest as _Bytes, d.meta.peer_digest)
    end
    (left, right)

primitive \nodoc\ _TestActivate
  fun apply(job: (_ActivatingPair | String)): (_RestoredPair | String) ? =>
    match \exhaustive\ job
    | let failure: String => return failure
    | let reading: _ActivatingPair =>
      var steps: USize = 0
      while steps < 64 do
        match \exhaustive\ reading.step()
        | _StepProgress => steps = steps + 1
        | let done: (_RestoredPair | String) => return done
        end
      end
      reading.dispose()
    end
    error

class \nodoc\ _TestResumed
  let run: _CutRun
  let _left: _PairDirectory
  let _right: _PairDirectory

  new create(
    h: pt.TestHelper,
    pair: _TestActivation,
    epoch: U64,
    receipt: (_LedgerReceipt | None) = None,
    digest: (_Bytes | None) = None)
    ?
  =>
    (let left, let right) = pair.activate(h, epoch, receipt, digest)?
    (let a, let source) = left.take()?
    (let b, let dest) = right.take()?
    _left = a
    _right = b
    run = _CutRun.bound(consume source, consume dest)
    _stale(h, left)
    _stale(h, right)
    left.dispose()
    right.dispose()
    _TestEpoch.disk(h, pair.c, epoch, epoch)?
    _TestEpoch.disk(h, pair.l, epoch, 0)?
    let pos: U64 =
      match receipt
      | let r: _LedgerReceipt => r.position
      else 0
      end
    let listener = run.listener as _Driver
    h.assert_eq[U64](pos, run.source.completed())
    h.assert_eq[U64](pos, listener.original_frame())
    h.assert_eq[U64](0, listener.completed())
    for driver in [run.source; listener].values() do
      let binding = driver._checkpoint_binding() as _CheckpointBinding box
      h.assert_eq[U64](epoch, (binding.epoch as _CommittedCoordEpoch).value)
      h.assert_eq[String](
        "checkpoint / read / driver sealed",
        driver._load_slot(0, "z", _CounterBytes(42)) as String)
    end

  fun _stale(h: pt.TestHelper, old: _RestoredPair) =>
    try
      old.take()?
      h.fail("repeated handoff")
    end

  fun ref dispose() =>
    _left.dispose()
    _right.dispose()
