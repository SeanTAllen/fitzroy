use crypto = "crypto"

// Both roles store the cluster ID and original frame position. The listener
// stores the prepared receipt. The connector records the digest from the
// listener image trailer. The caller keeps the driver paused throughout.
primitive _PairImage
  fun magic(): String => "FZWC\x02"

  fun accepts(spec: _CommittedCoordSpec, position: U64, frame: U64): Bool =>
    (position >= frame) and ((not spec.one_per_frame) or (position == frame))

  fun prepare(
    spec: _CommittedCoordSpec,
    saved: _EpochRecord,
    confirmed: _WorkerDecision,
    request: _CoordPrepare,
    vote: _OutputPrepared,
    driver: _Driver,
    pause: _DriverPause,
    output: _ImageOutput,
    max_entries: USize = 64,
    max_bytes: USize = 262_144)
    : (_Snapshot | String)
  =>
    if spec.role isnt _CoordListenerRole then
      return "checkpoint / write / wrong worker role"
    end
    let position = request.position
    if not accepts(spec, position, driver.original_frame()) then
      return "checkpoint / write / position mismatch"
    end
    let agrees =
      try
        (confirmed.session == saved.epoch) and
          (vote.receipt.cp_id == request.cp_id) and
          _CommittedImage._agrees_with(
            spec.binding(saved.cluster_id)?, confirmed, vote, position)
      else false
      end
    if not agrees then
      return "checkpoint / write / inconsistent output decision"
    end
    _write(
      spec,
      saved,
      request,
      vote.receipt,
      driver,
      pause,
      output,
      max_entries,
      max_bytes)

  // PREPARED carries no position. Keep the original request and its pause
  // together until the listener replies.
  fun decide(
    spec: _CommittedCoordSpec,
    saved: _EpochRecord,
    previous: (_ImageMeta | None),
    request: _CoordPrepare,
    prepared: _CoordPrepared,
    driver: _Driver,
    pause: _DriverPause,
    output: _ImageOutput,
    max_entries: USize = 64,
    max_bytes: USize = 262_144)
    : (_Snapshot | String)
  =>
    if spec.role isnt _CoordConnectorRole then
      return "checkpoint / write / wrong worker role"
    end
    let reason = "checkpoint / write / invalid checkpoint metadata"
    match previous
    | let prior: _ImageMeta =>
      if (not prior.valid_for(_CoordConnectorRole)) or
        (prior.position < prior.cp_id)
      then
        return reason
      end
    end
    let meta =
      _ImageMeta(
        prepared.cp_id,
        request.position,
        prepared.epoch,
        prepared.digest)
    if (saved.min_peer_epoch != saved.epoch) or
      (request.position != pause.position) or
      (request.cp_id != prepared.cp_id) or (request.epoch != prepared.epoch) or
      (not meta.valid_for(_CoordConnectorRole)) or (not meta.follows(previous))
    then
      return reason
    end
    _write(
      spec,
      saved,
      request,
      prepared.digest,
      driver,
      pause,
      output,
      max_entries,
      max_bytes)

  fun _write(
    spec: _CommittedCoordSpec,
    saved: _EpochRecord,
    request: _CoordPrepare,
    evidence: (_Bytes | _LedgerReceipt),
    driver: _Driver,
    pause: _DriverPause,
    output: _ImageOutput,
    max_entries: USize,
    max_bytes: USize)
    : (_Snapshot | String)
  =>
    if (max_entries == 0) or (max_bytes == 0) then
      return "checkpoint / write / invalid budget"
    end
    if (not saved.valid_for(spec.role, spec.spec_digest)) or
      (request.epoch != saved.epoch) or (request.epoch == U64.max_value()) or
      (request.position < request.cp_id)
    then
      return "checkpoint / write / invalid checkpoint metadata"
    end
    if not driver.is_paused(pause) then
      return "checkpoint / write / driver not paused"
    end
    let binding =
      match driver._checkpoint_binding()
      | let b: _CheckpointBinding box if b.description == spec.description => b
      else return "checkpoint / write / incompatible driver"
      end
    match binding.epoch
    | let ep: _CommittedCoordEpoch if ep.value == request.epoch => None
    else return "checkpoint / write / incompatible checkpoint epoch"
    end
    let stages =
      match \exhaustive\ _Checkpoint._stages(binding, request.position)
      | let list: Array[_SnapshotStage] => list
      | let reason: String => return reason
      end
    let writer =
      try _ImageWriter(output, spec.limits, crypto.Digest.sha256()?)
      else
        return _CheckpointError.image("checkpoint / write", _ImageDigestError)
      end
    match writer._header_pair(spec, saved.cluster_id, request, evidence)
    | let problem: _ImageError =>
      return _CheckpointError.image("checkpoint / write", problem)
    end
    _Snapshot._create(
      request.position,
      _SnapshotWorking(driver, pause, stages, writer),
      max_entries,
      max_bytes,
      _CallerPause)

  fun restore_connector(
    spec: _CommittedCoordSpec,
    saved: _EpochRecord,
    active: U64,
    input: _ImageInput,
    max_entries: USize = 64,
    max_bytes: USize = 262_144,
    expected: (_Bytes | None) = None)
    : (_PairConnectorRestore | String)
  =>
    let reader =
      match \exhaustive\ _reader(
        spec, _CoordConnectorRole, saved, active, input, max_entries, max_bytes)
      | let found: _ImageReader => found
      | let reason: String => return reason
      end
    let meta =
      match reader._header_pair(spec, saved)
      | let parsed: _ImageMeta => parsed
      | let problem: _ImageError =>
        return _CheckpointError.image("checkpoint / read", problem)
      else return "checkpoint / read / invalid checkpoint image"
      end
    match \exhaustive\
      _load(spec, active, reader, expected, max_entries, max_bytes)
    | let job: _Restore =>
      _PairConnectorRestore._create(job, saved.cluster_id, active, meta)
    | let reason: String => reason
    end

  fun restore_listener(
    spec: _CommittedCoordSpec,
    saved: _EpochRecord,
    active: U64,
    decision: _PairDecision,
    input: _ImageInput,
    max_entries: USize = 64,
    max_bytes: USize = 262_144)
    : (_CommittedRestore | String)
  =>
    let reader =
      match \exhaustive\ _reader(
        spec, _CoordListenerRole, saved, active, input, max_entries, max_bytes)
      | let found: _ImageReader => found
      | let reason: String => return reason
      end
    let meta = decision.meta
    let mismatch = "checkpoint / read / checkpoint metadata mismatch"
    if (decision.active_epoch != active) or
      (not _DigestBytes.equal(decision.cluster_id, saved.cluster_id)) or
      (not meta.valid_for(_CoordConnectorRole))
    then
      return mismatch
    end
    let receipt =
      match reader._header_pair(spec, saved)
      | let r: _LedgerReceipt => r
      | let problem: _ImageError =>
        return _CheckpointError.image("checkpoint / read", problem)
      else return "checkpoint / read / invalid checkpoint image"
      end
    if (receipt.cp_id != meta.cp_id) or (receipt.position != meta.position) or
      (receipt.epoch != meta.commit_epoch)
    then
      return mismatch
    end
    match \exhaustive\
      _load(spec, active, reader, meta.peer_digest, max_entries, max_bytes)
    | let job: _Restore => _CommittedRestore._create(job, receipt)
    | let reason: String => reason
    end

  fun _reader(
    spec: _CommittedCoordSpec,
    role: _CoordRole,
    saved: _EpochRecord,
    active: U64,
    input: _ImageInput,
    max_entries: USize,
    max_bytes: USize)
    : (_ImageReader | String)
  =>
    if (max_entries == 0) or (max_bytes == 0) then
      return "checkpoint / read / invalid budget"
    end
    if spec.role isnt role then
      return "checkpoint / read / wrong worker role"
    end
    if (not saved.valid_for(role, spec.spec_digest)) or (active <= saved.epoch)
    then
      return "checkpoint / read / invalid epoch"
    end
    _new_reader(spec, input)

  fun _new_reader(spec: _CommittedCoordSpec, input: _ImageInput)
    : (_ImageReader | String)
  =>
    try _ImageReader(input, spec.limits, crypto.Digest.sha256()?)
    else _CheckpointError.image("checkpoint / read", _ImageDigestError)
    end

  // The connector can reserve epochs without contacting the listener.
  // Inspect each image with a temporary driver bound to the epoch from
  // pair.epoch. Recovery binds the selected state at the negotiated epoch.
  fun _inspect(
    spec: _CommittedCoordSpec,
    saved: _EpochRecord,
    input: _ImageInput,
    max_entries: USize,
    max_bytes: USize)
    : (_PairInspection | String)
  =>
    let reader =
      match \exhaustive\ _new_reader(spec, input)
      | let err: String => return err
      | let found: _ImageReader => found
      end
    let header =
      match \exhaustive\ reader._header_pair(spec, saved)
      | let problem: _ImageError =>
        return _CheckpointError.image("checkpoint / read", problem)
      | let evidence: (_ImageMeta | _LedgerReceipt) => evidence
      end
    match \exhaustive\
      _load(spec, saved.epoch, reader, None, max_entries, max_bytes)
    | let job: _Restore => _PairInspection._create(job, header)
    | let err: String => err
    end

  fun _load(
    spec: _CommittedCoordSpec,
    active: U64,
    reader: _ImageReader,
    expected: (_Bytes | None),
    max_entries: USize,
    max_bytes: USize)
    : (_Restore | String)
  =>
    let driver =
      try spec._bind_restore(active, reader.position())?
      else return "checkpoint / read / cannot bind pipeline"
      end
    _Restore._create(
      _RestoreLoading(consume driver, reader, spec.limits.size(), expected),
      max_entries,
      max_bytes)

// The decision selects a listener image. It says nothing about whether
// the receiver has published the interval.
class val _PairDecision
  let cluster_id: _Bytes
  let active_epoch: U64
  let meta: _ImageMeta

  new val _create(cluster: _Bytes, active: U64, meta': _ImageMeta) =>
    cluster_id = cluster
    active_epoch = active
    meta = meta'

class _PairConnectorRestore
  let _restore: _Restore
  let _cluster: _Bytes
  let _active: U64
  let _meta: _ImageMeta

  new _create(job: _Restore, cluster: _Bytes, active: U64, meta: _ImageMeta) =>
    _restore = job
    _cluster = cluster
    _active = active
    _meta = meta

  fun ref step(): (_StepProgress | (_Driver iso^, _PairDecision) | String) =>
    match \exhaustive\ _restore.step()
    | _StepProgress => _StepProgress
    | let d: _Driver iso =>
      (consume d, _PairDecision._create(_cluster, _active, _meta))
    | let reason: String => reason
    end

  fun ref abort() => _restore.abort()
