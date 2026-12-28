class _PairHandoff
  var _dir: (_PairDirectory | None)
  var _driver: (_Driver iso | None)

  new _create(d: _PairDirectory, driver: _Driver iso) =>
    _dir = d
    _driver = consume driver

  fun ref dispose() =>
    _driver = None
    match (_dir = None)
    | let d: _PairDirectory => d.dispose()
    end

  fun ref take(): (_PairDirectory, _Driver iso^) ? =>
    match ((_dir = None), (_driver = None))
    | (let d: _PairDirectory, let driver: _Driver iso) => (d, consume driver)
    else error
    end

class _RestoredConnector
  embed _handoff: _PairHandoff
  let saved: _VerifiedPairStore
  let installed: _EpochRecord
  let proposal: _PairProposal
  let decision: (_PairDecision | None)

  new _create(
    d: _PairDirectory,
    driver: _Driver iso,
    saved': _VerifiedPairStore,
    record: _EpochRecord,
    proposal': _PairProposal,
    decision': (_PairDecision | None))
  =>
    _handoff = _PairHandoff._create(d, consume driver)
    saved = saved'
    installed = record
    proposal = proposal'
    decision = decision'

  fun ref dispose() => _handoff.dispose()

  fun ref take(): (_PairDirectory, _Driver iso^) ? => _handoff.take()?

  fun ref authorize(): (_WaitingConnector | String) =>
    try
      (let d, let driver) = take()?
      _WaitingConnector._create(d, consume driver, this)
    else _PairEpochWrite.closed()
    end

class _RestoredListener
  embed _handoff: _PairHandoff
  let saved: _VerifiedPairStore
  let installed: _EpochRecord
  let proposal: _PairProposal
  let receipt: (_LedgerReceipt | None)

  new _create(
    d: _PairDirectory,
    driver: _Driver iso,
    saved': _VerifiedPairStore,
    record: _EpochRecord,
    proposal': _PairProposal,
    receipt': (_LedgerReceipt | None))
  =>
    _handoff = _PairHandoff._create(d, consume driver)
    saved = saved'
    installed = record
    proposal = proposal'
    receipt = receipt'

  fun ref dispose() => _handoff.dispose()

  fun ref take(): (_PairDirectory, _Driver iso^) ? => _handoff.take()?

  fun ref reconcile(auth: _PairAuthorization)
    : (_ReconcilingListener | String)
  =>
    try
      (let d, let driver) = take()?
      if not proposal.matches(auth.proposal) then
        d.dispose()
        return "checkpoint / authorization mismatch"
      end
      match \exhaustive\ _PairResolution(d, this)
      | let err: String =>
        d.dispose()
        err
      | let start: _WorkerDecision =>
        _ReconcilingListener._create(d, consume driver, this, start)
      end
    else _PairEpochWrite.closed()
    end
