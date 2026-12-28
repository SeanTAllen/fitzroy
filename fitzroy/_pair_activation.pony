type _PairLoad is (_PairConnectorRestore | _CommittedRestore)

primitive _PairActivation
  fun apply(
    d: _PairDirectory,
    saved: _VerifiedPairStore,
    installed: _EpochRecord,
    proposal: _PairProposal,
    entries: USize,
    bytes: USize)
    : (_ActivatingPair | String)
  =>
    if (entries == 0) or (bytes == 0) then
      d.dispose()
      return "checkpoint / read / invalid budget"
    end
    let msg = proposal.recover_msg
    let target =
      match \exhaustive\ msg.action
      | _ActionFresh | _ActionDiscardPreparedAndFresh =>
        return _ActivatingPair._create(d, saved, installed, proposal)
      | let a: _ActionRestoreCurrent =>
        _ImageMeta(
          a.cp_id, a.position, a.commit_epoch, a.expected_listener_digest)
      | let a: _ActionDiscardPreparedAndRestoreCurrent =>
        _ImageMeta(
          a.cp_id, a.position, a.commit_epoch, a.expected_listener_digest)
      | let a: _ActionRollForwardPrepared =>
        _ImageMeta(
          a.cp_id, a.position, a.commit_epoch, a.expected_listener_digest)
      end
    let name =
      match (installed.role, msg.action)
      | (_CoordListenerRole, let _: _ActionRollForwardPrepared) =>
        _PairMarkers.prepared()
      else _PairMarkers.current()
      end
    let fd =
      match \exhaustive\ _PairFile.open(d, name)
      | let file: _OwnedFD => file
      | let err: String =>
        d.dispose()
        return err
      end
    let decision =
      _PairDecision._create(msg.cluster_id, msg.active_epoch, target)
    let input = d.io.worker_input(fd)
    match \exhaustive\
      _load(saved, installed.epoch, decision, input, entries, bytes)
    | let job: _PairLoad =>
      let input_job = _PairInput(fd, job)
      _ActivatingPair._create(d, saved, installed, proposal, input_job)
    | let err: String =>
      let closed = _PairFile.close(d, fd)
      d.dispose()
      match closed
      | let failure: String => failure
      else err
      end
    end

  fun _load(
    saved: _VerifiedPairStore box,
    active: U64,
    decision: _PairDecision,
    input: _ImageInput,
    entries: USize,
    bytes: USize)
    : (_PairLoad | String)
  =>
    let prior =
      match saved.epoch
      | let record: _EpochRecord => record
      else return "checkpoint / read / missing checkpoint epoch"
      end
    match \exhaustive\ saved.spec.role
    | _CoordConnectorRole =>
      // The proposal identifies the listener file. The connector must
      // check its own file against the digest from the earlier inspection.
      let digest =
        match saved.current
        | let proof: _PairProof => proof.digest
        else return "checkpoint / read / missing connector proof"
        end
      _PairImage.restore_connector(
        saved.spec, prior, active, input, entries, bytes, digest)
    | _CoordListenerRole =>
      _PairImage.restore_listener(
        saved.spec, prior, active, decision, input, entries, bytes)
    end

class _PairInput
  let fd: _OwnedFD
  let job: _PairLoad

  new create(fd': _OwnedFD, job': _PairLoad) =>
    fd = fd'
    job = job'

  fun ref step()
    : ( _StepProgress
      | String
      | (_Driver iso^, _PairDecision)
      | (_Driver iso^, _LedgerReceipt) )
  =>
    match \exhaustive\ job
    | let c: _PairConnectorRestore => c.step()
    | let l: _CommittedRestore => l.step()
    end
