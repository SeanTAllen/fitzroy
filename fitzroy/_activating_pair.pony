type _RestoredPair is (_RestoredConnector | _RestoredListener)

class _ActivatingPair
  var _dir: (_PairDirectory | None)
  let _saved: _VerifiedPairStore
  let _installed: _EpochRecord
  let _proposal: _PairProposal
  var _input: (_PairInput | None)

  new _create(
    d: _PairDirectory,
    saved: _VerifiedPairStore,
    installed: _EpochRecord,
    proposal: _PairProposal,
    input: (_PairInput | None) = None)
  =>
    _dir = d
    _saved = saved
    _installed = installed
    _proposal = proposal
    _input = input

  fun ref dispose(): (String | None) =>
    match (_dir = None)
    | let d: _PairDirectory =>
      let result =
        match (_input = None)
        | let reading: _PairInput =>
          reading.job.abort()
          _PairFile.close(d, reading.fd)
        end
      d.dispose()
      result
    end

  fun ref step(): (_StepProgress | _RestoredPair | String) =>
    let d =
      match (_dir = None)
      | let dir: _PairDirectory => dir
      else return "checkpoint / read / activation closed"
      end
    let reading =
      match (_input = None)
      | let work: _PairInput => work
      else return _fresh(d)
      end
    match \exhaustive\ reading.step()
    | _StepProgress =>
      _dir = d
      _input = reading
      _StepProgress
    | let reason: String =>
      let closed = _PairFile.close(d, reading.fd)
      d.dispose()
      match closed
      | let err: String => err
      else reason
      end
    | (let driver: _Driver iso, let decision: _PairDecision) =>
      match _PairFile.close(d, reading.fd)
      | let err: String =>
        d.dispose()
        err
      else
        _RestoredConnector._create(
          d, consume driver, _saved, _installed, _proposal, decision)
      end
    | (let driver: _Driver iso, let receipt: _LedgerReceipt) =>
      match _PairFile.close(d, reading.fd)
      | let err: String =>
        d.dispose()
        err
      else
        _RestoredListener._create(
          d, consume driver, _saved, _installed, _proposal, receipt)
      end
    end

  fun ref _fresh(d: _PairDirectory): (_RestoredPair | String) =>
    match \exhaustive\ _saved.spec.bind_fresh(_installed.epoch)
    | let err: String =>
      d.dispose()
      err
    | let driver: _Driver iso =>
      match \exhaustive\ _installed.role
      | _CoordConnectorRole =>
        _RestoredConnector._create(
          d, consume driver, _saved, _installed, _proposal, None)
      | _CoordListenerRole =>
        _RestoredListener._create(
          d, consume driver, _saved, _installed, _proposal, None)
      end
    end
