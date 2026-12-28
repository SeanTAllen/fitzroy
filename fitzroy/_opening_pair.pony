class _VerifiedPairStore
  var _dir: (_PairDirectory | None)
  let spec: _CommittedCoordSpec
  let epoch: _PairEpoch
  let pending: Bool
  let current: (_PairProof | None)
  let prepared: (_PairProof | None)

  new _create(
    dir: _PairDirectory,
    spec': _CommittedCoordSpec,
    epoch': _PairEpoch,
    pending': Bool,
    current': (_PairProof | None),
    prepared': (_PairProof | None))
  =>
    _dir = dir
    spec = spec'
    epoch = epoch'
    pending = pending'
    current = current'
    prepared = prepared'

  fun ref dispose() =>
    match (_dir = None)
    | let d: _PairDirectory => d.dispose()
    end

  fun cluster(): _Bytes =>
    match \exhaustive\ epoch
    | let u: _UnusedPair => u.cluster_id
    | let r: _EpochRecord => r.cluster_id
    end

  fun floor(): U64 =>
    match epoch
    | let r: _EpochRecord => r.min_peer_epoch
    else 0
    end

  fun summary(): (_PairSummary | String) =>
    if _dir is None then return _PairEpochWrite.closed() end
    _summary()

  fun _summary(): (_PairSummary | String) =>
    if spec.role isnt _CoordListenerRole then
      return _PairStorage._role_error()
    end
    let active: U64 =
      match epoch
      | let r: _EpochRecord => r.epoch
      else 0
      end
    try
      _PairSummary(
        spec.wire_description,
        cluster(),
        active,
        pending,
        _claim(current)?,
        _claim(prepared)?)
    else
      "checkpoint / inconsistent state"
    end

  fun _claim(proof: (_PairProof | None)): (_PairClaim | None) ? =>
    match proof
    | let p: _PairProof =>
      let r = p.header as _LedgerReceipt
      let meta = _ImageMeta(r.cp_id, r.position, r.epoch, _DigestBytes.zero())
      _PairClaim(meta, p.digest)
    end

  fun ref reserve(peer: _PairSummary): (_ReservedPair | String) =>
    let d =
      match (_dir = None)
      | let dir: _PairDirectory => dir
      else return _PairEpochWrite.closed()
      end
    match \exhaustive\ _PairAgreement.propose(this, peer)
    | let err: String =>
      d.dispose()
      err
    | let proposal: _PairProposal =>
      let active = proposal.recover_msg.active_epoch
      match \exhaustive\
        _PairEpochWrite.begin(d, this, active, floor(), "reserve-")
      | let err: String => err
      | let installed: _EpochRecord =>
        _ReservedPair._create(d, this, installed, proposal)
      end
    end

  fun ref adopt(message: _PairProposal): (_AdoptedPair | String) =>
    let d =
      match (_dir = None)
      | let dir: _PairDirectory => dir
      else return _PairEpochWrite.closed()
      end
    let result =
      match \exhaustive\ _summary()
      | let err: String => err
      | let local: _PairSummary => _PairAgreement.validate(local, message)
      end
    match result
    | let failure: String =>
      d.dispose()
      return failure
    end
    let active = message.recover_msg.active_epoch
    match \exhaustive\ _PairEpochWrite.begin(d, this, active, 0, "adopt-")
    | let err: String => err
    | let installed: _EpochRecord =>
      _AdoptedPair._create(d, this, installed, _PairReady(message))
    end

class _PairRead
  let inspection: _PairInspection
  let fd: _OwnedFD

  new create(job: _PairInspection, file: _OwnedFD) =>
    inspection = job
    fd = file

// Check both files before handing off the lock. Even a preparation that
// recovery might discard must extend the current receipt.
class _OpeningPair
  var _dir: (_PairDirectory | None)
  let _spec: _CommittedCoordSpec
  let _epoch: _PairEpoch
  let _images: _PairImages
  let _entries: USize
  let _bytes: USize
  var _read: (_PairRead | None) = None
  var _current: (_PairProof | None) = None

  new _create(
    dir: _PairDirectory,
    spec: _CommittedCoordSpec,
    epoch: _PairEpoch,
    images: _PairImages,
    entries: USize,
    bytes: USize)
  =>
    _dir = dir
    _spec = spec
    _epoch = epoch
    _images = images
    _entries = entries
    _bytes = bytes

  fun ref dispose(): (String | None) =>
    match (_dir = None)
    | let d: _PairDirectory =>
      let result =
        match (_read = None)
        | let job: _PairRead =>
          job.inspection.abort()
          _PairFile.close(d, job.fd)
        end
      d.dispose()
      result
    end

  fun ref step(): (_StepProgress | _VerifiedPairStore | String) =>
    let d =
      match (_dir = None)
      | let dir: _PairDirectory => dir
      else return "checkpoint / storage / opening closed"
      end
    let first = _images.current and (_current is None)
    if (not first) and (not _images.prepared) then return _finish(d, None) end
    let job =
      match (_read = None)
      | let work: _PairRead => work
      else
        let name =
          if first then _PairMarkers.current() else _PairMarkers.prepared() end
        match \exhaustive\ _open(d, name)
        | let work: _PairRead => work
        | let err: String =>
          d.dispose()
          return err
        end
      end
    let result =
      match \exhaustive\ job.inspection.step()
      | _StepProgress =>
        _read = job
        _dir = d
        return _StepProgress
      | let done: (_PairProof | String) => done
      end
    match _PairFile.close(d, job.fd)
    | let err: String =>
      d.dispose()
      return err
    end
    match \exhaustive\ result
    | let err: String =>
      d.dispose()
      err
    | let proof: _PairProof =>
      if not first then return _finish(d, proof) end
      _current = proof
      if _images.prepared then
        _dir = d
        _StepProgress
      else _finish(d, None)
      end
    end

  fun _finish(d: _PairDirectory, prepared: (_PairProof | None))
    : (_VerifiedPairStore | String)
  =>
    match prepared
    | let next: _PairProof =>
      if not _follows(next) then
        d.dispose()
        return "checkpoint / storage / inconsistent prepared receipt"
      end
    end
    _VerifiedPairStore._create(
      d, _spec, _epoch, _images.pending, _current, prepared)

  fun _follows(next: _PairProof): Bool =>
    try
      let head =
        match _current
        | let p: _PairProof => p.header as _LedgerReceipt
        end
      (next.header as _LedgerReceipt).follows(head)
    else false
    end

  fun _open(d: _PairDirectory, name: String): (_PairRead | String) =>
    let saved =
      match _epoch
      | let ep: _EpochRecord => ep
      else return "checkpoint / storage / image before first session"
      end
    let fd =
      match \exhaustive\ _PairFile.open(d, name)
      | let err: String => return err
      | let file: _OwnedFD => file
      end
    match \exhaustive\
      _PairImage._inspect(_spec, saved, d.io.worker_input(fd), _entries, _bytes)
    | let work: _PairInspection => _PairRead(work, fd)
    | let err: String =>
      match _PairFile.close(d, fd)
      | let failure: String => failure
      else err
      end
    end

primitive _PairFile
  fun open(d: _PairDirectory, name: String): (_OwnedFD | String) =>
    if d.io.fail("recover-open") then
      return "checkpoint / storage / open pair image failed"
    end
    let fd =
      match \exhaustive\ _StorageUtil.open_regular_readonly(d.dir, d.fd, name)
      | let err: String => return err
      | let file: _OwnedFD => file
      end
    d.io.after("recover-open")
    fd

  fun close(d: _PairDirectory, fd: _OwnedFD): (String | None) =>
    if (not fd.close_checked()) or d.io.fail("recover-close") then
      return "checkpoint / storage / close pair image failed"
    end
    d.io.after("recover-close")
    None
