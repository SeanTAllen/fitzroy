class val _PairAuthorization
  let proposal: _PairProposal

  new val create(p: _PairProposal) => proposal = p

class val _PairReconciled
  let proposal: _PairProposal

  new val create(p: _PairProposal) => proposal = p

class _WaitingConnector
  embed _handoff: _PairHandoff
  let _restored: _RestoredConnector
  let message: _PairAuthorization

  new _create(d: _PairDirectory, driver: _Driver iso, prior: _RestoredConnector)
  =>
    _handoff = _PairHandoff._create(d, consume driver)
    _restored = prior
    message = _PairAuthorization(prior.proposal)

  fun ref dispose() => _handoff.dispose()

  fun ref accept(reply: _PairReconciled): (_ReconciledConnector | String) =>
    try
      (let d, let driver) = _handoff.take()?
      if not message.proposal.matches(reply.proposal) then
        d.dispose()
        return "checkpoint / reconciliation mismatch"
      end
      _ReconciledConnector._create(d, consume driver, _restored)
    else _PairEpochWrite.closed()
    end

class _ReconciledConnector
  embed _handoff: _PairHandoff
  let restored: _RestoredConnector

  new _create(d: _PairDirectory, driver: _Driver iso, prior: _RestoredConnector)
  =>
    _handoff = _PairHandoff._create(d, consume driver)
    restored = prior

  fun ref dispose() => _handoff.dispose()

  fun ref take(): (_PairDirectory, _Driver iso^) ? => _handoff.take()?
