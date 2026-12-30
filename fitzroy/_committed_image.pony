use crypto = "crypto"

// A local committed checkpoint records the job description, completed
// position, checkpoint ID, creation epoch, lineage and receipt before the
// keyed sections. One digest covers the header and all sections.
primitive _CommittedImage
  fun magic(): String => "FZWC\x01"

  // The owner keeps the driver and its job, reservation and confirmed
  // decision together. A local driver has no lineage of its own.
  fun snapshot(
    spec: _CommittedSpec,
    confirmed: _WorkerDecision,
    prepared: _OutputPrepared,
    driver: _Driver,
    pause: _DriverPause,
    output: _ImageOutput,
    max_entries: USize = 64,
    max_bytes: USize = 262_144)
    : (_Snapshot | String)
  =>
    if not _agrees(spec, confirmed, prepared, driver, pause.position) then
      return "checkpoint / write / inconsistent output decision"
    end
    let plan =
      match \exhaustive\ _Checkpoint._prepare_snapshot(
        driver, max_entries, max_bytes, pause)
      | let p: _PreparedSnapshot => p
      | let err: String => return err
      | _DriverBusy => return "checkpoint / write / driver busy"
      end
    let ready =
      match \exhaustive\ plan._claim_ready()
      | let active: _PreparedReady => active
      | let err: String => return err
      end
    if (ready.epoch isnt None) or
      (ready.description != spec.replay.description)
    then
      return "checkpoint / write / incompatible driver"
    end
    let writer =
      try _ImageWriter(output, ready.limits, crypto.Digest.sha256()?)
      else
        return _CheckpointError.image("checkpoint / write", _ImageDigestError)
      end
    match writer._header_committed(
      spec.description, ready.position, confirmed.session, prepared.receipt)
    | let problem: _ImageError =>
      return _CheckpointError.image("checkpoint / write", problem)
    end
    plan._finish_start(ready, writer, _CallerPause)

  fun _agrees(
    spec: _CommittedSpec,
    confirmed: _WorkerDecision,
    prepared: _OutputPrepared,
    driver: _Driver box,
    position: U64)
    : Bool
  =>
    try
      _agrees_with(
        spec.binding(confirmed.binding.lineage)?,
        confirmed,
        prepared,
        position,
        driver.finalized())
    else false
    end

  fun _agrees_with(
    expected: _LedgerBinding,
    confirmed: _WorkerDecision,
    prepared: _OutputPrepared,
    position: U64,
    finalized: Bool = false)
    : Bool
  =>
    let binding = confirmed.binding
    let prior = prepared.prior.state
    let vote = prepared.receipt
    binding.matches(expected) and
      prior.binding.matches(binding) and
      (prior.fence == confirmed.session) and
      _SameHead(prior.head, confirmed.receipt) and (prior.next is None) and
      prepared.prior.can_advance() and vote.binding.matches(binding) and
      (vote.epoch == confirmed.session) and (vote.position == position) and
      (vote.terminal() == finalized) and vote.valid() and
      vote.follows(confirmed.receipt)

  // Check the image against the reservation from before this restart.
  // Advancing first could make a future decision look valid on retry.
  fun restore(
    spec: _CommittedSpec,
    saved: _WorkerEpoch,
    input: _ImageInput,
    max_entries: USize = 64,
    max_bytes: USize = 262_144)
    : (_CommittedRestore | String)
  =>
    if (max_entries == 0) or (max_bytes == 0) then
      return "checkpoint / read / invalid budget"
    end
    let reader =
      try _ImageReader(input, spec.replay.limits, crypto.Digest.sha256()?)
      else
        return _CheckpointError.image("checkpoint / read", _ImageDigestError)
      end
    let receipt =
      match \exhaustive\ reader._header_committed(spec, saved)
      | let found: _LedgerReceipt => found
      | let problem: _ImageError =>
        return _CheckpointError.image("checkpoint / read", problem)
      end
    let driver = spec._bind_at(reader.position())
    let loading =
      _RestoreLoading(consume driver, reader, spec.replay.limits.size())
    let job = _Restore._create(loading, max_entries, max_bytes)
    _CommittedRestore._create(job, receipt)

class _CommittedRestore
  let _restore: _Restore
  let _receipt: _LedgerReceipt

  new _create(restore: _Restore, receipt: _LedgerReceipt) =>
    _restore = restore
    _receipt = receipt

  fun ref step(): (_StepProgress | (_Driver iso^, _LedgerReceipt) | String) =>
    match \exhaustive\ _restore.step()
    | _StepProgress => _StepProgress
    | let driver: _Driver iso =>
      if driver.finalized() != _receipt.terminal() then
        return "checkpoint / read / inconsistent final interval"
      end
      (consume driver, _receipt)
    | let reason: String => reason
    end

  fun ref abort() => _restore.abort()
