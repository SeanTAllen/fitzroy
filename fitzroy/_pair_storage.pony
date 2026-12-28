use files = "files"

class val _UnusedPair
  let cluster_id: _Bytes

  new val create(id: _Bytes) => cluster_id = id

type _PairEpoch is (_UnusedPair | _EpochRecord)

primitive _PairEpochFile
  fun magic(): String => "FZPE\x01"

  fun encode(record: _EpochRecord): (_Bytes | String) =>
    if not record.valid_self(record.role) then
      return "checkpoint / storage / invalid pair epoch"
    end
    _EpochFile._encode(record, magic())

  fun initial(spec: _CommittedCoordSpec, id: _Bytes): (_Bytes | String) =>
    if not _ClusterIdBytes.valid(id) then
      return "checkpoint / storage / invalid cluster ID"
    end
    let record = _EpochRecord(spec.role, id, 0, 0, spec.spec_digest)
    _EpochFile._encode(record, magic())

  fun unused(spec: _CommittedCoordSpec, data: _Bytes): (_Bytes | String) =>
    match \exhaustive\ decode(spec, data)
    | let err: String => err
    | let fresh: _UnusedPair => fresh.cluster_id
    | let _: _EpochRecord => "checkpoint / storage / pair already in use"
    end

  fun decode(spec: _CommittedCoordSpec, data: _Bytes): (_PairEpoch | String) =>
    let invalid = "checkpoint / storage / incompatible pair epoch"
    match \exhaustive\ _EpochFile._parse(data, magic())
    | let err: String => err
    | let r: _EpochRecord =>
      if r.epoch == 0 then
        if (r.role isnt spec.role) or
          (not _ClusterIdBytes.valid(r.cluster_id)) or
          (not _DigestBytes.equal(spec.spec_digest, r.spec_digest)) or
          (r.min_peer_epoch != 0)
        then
          return invalid
        end
        _UnusedPair(r.cluster_id)
      elseif r.valid_for(spec.role, spec.spec_digest) then
        r
      else invalid
      end
    end

primitive _PairStorage
  fun init_connector(
    path: files.FilePath,
    spec: _CommittedCoordSpec,
    gen: _ClusterIdGen = _CryptoClusterIdGen,
    ops: (_LedgerOps | None) = None)
    : (_Bytes | _StoreLocked | String)
  =>
    if spec.role isnt _CoordConnectorRole then return _role_error() end
    _claim(path, spec, gen, ops)

  fun init_listener(
    path: files.FilePath,
    spec: _CommittedCoordSpec,
    cluster_id: _Bytes,
    ops: (_LedgerOps | None) = None)
    : (_Bytes | _StoreLocked | String)
  =>
    if spec.role isnt _CoordListenerRole then return _role_error() end
    if not _ClusterIdBytes.valid(cluster_id) then
      return "checkpoint / storage / invalid cluster ID"
    end
    _claim(path, spec, cluster_id, ops)

  fun _role_error(): String => "checkpoint / storage / wrong worker role"

  fun _claim(
    path: files.FilePath,
    spec: _CommittedCoordSpec,
    identity: (_ClusterIdGen | _Bytes),
    ops: (_LedgerOps | None))
    : (_Bytes | _StoreLocked | String)
  =>
    match \exhaustive\ _StoreFiles.open(path, _PairNames(spec.role), true, ops)
    | let err: (_StoreLocked | String) => err
    | (let d: _PairDirectory, let stage: _StoreStage) =>
      let result =
        match \exhaustive\ stage
        | let s: _ProvisionStage => _provision(d, s, spec, identity)
        | let _: (_WorkerImages | _PairImages) =>
          "checkpoint / storage / incompatible directory"
        end
      d.dispose()
      result
    end

  fun _provision(
    d: _PairDirectory,
    stage: _ProvisionStage,
    spec: _CommittedCoordSpec,
    identity: (_ClusterIdGen | _Bytes))
    : (_Bytes | String)
  =>
    let id =
      match \exhaustive\ stage
      | _ExistingLedger | _FinishLedger =>
        let bytes =
          match \exhaustive\ _ReadWorkerEpoch(d)
          | let err: String => return err
          | let data: _Bytes => data
          end
        let saved =
          match \exhaustive\ _PairEpochFile.unused(spec, bytes)
          | let err: String => return err
          | let stored: _Bytes => stored
          end
        match identity
        | let requested: _Bytes =>
          if not _DigestBytes.equal(saved, requested) then
            return "checkpoint / storage / cluster ID mismatch"
          end
        end
        // A crash can interrupt the directory sync after the epoch rename
        // or after marker removal. Preserve the published ID in both cases.
        match _StoreFiles.sync(d, "publish")
        | let failure: String => return failure
        end
        saved
      | _StartLedger | _ResumeLedger | _PublishLedger =>
        let fresh =
          match \exhaustive\ identity
          | let supplied: _Bytes => supplied
          | let gen: _ClusterIdGen =>
            let generated =
              try gen()?
              else return "checkpoint / storage / identity generation failed"
              end
            d.io.after("generate")
            generated
          end
        match \exhaustive\ _PairEpochFile.initial(spec, fresh)
        | let err: String => return err
        | let data: _Bytes =>
          match _StoreFiles.install(d, data, d.io.scoped("init-"))
          | let failure: String => return failure
          end
        end
        fresh
      end
    match _StoreFiles.confirm(d, stage)
    | let err: String => return err
    end
    id

  fun open(
    path: files.FilePath,
    spec: _CommittedCoordSpec,
    expected_cluster: _Bytes,
    ops: (_LedgerOps | None) = None,
    max_entries: USize = 64,
    max_bytes: USize = 262_144)
    : (_OpeningPair | _StoreLocked | String)
  =>
    if (max_entries == 0) or (max_bytes == 0) then
      return "checkpoint / read / invalid budget"
    end
    if not _ClusterIdBytes.valid(expected_cluster) then
      return "checkpoint / storage / invalid cluster ID"
    end
    match \exhaustive\ _StoreFiles.open(path, _PairNames(spec.role), false, ops)
    | let err: (_StoreLocked | String) => err
    | (let d: _PairDirectory, let stage: _StoreStage) =>
      let result =
        match \exhaustive\ stage
        | let images: _PairImages =>
          _begin(d, spec, expected_cluster, images, max_entries, max_bytes)
        | let _: (_ProvisionStage | _WorkerImages) =>
          "checkpoint / storage / incompatible directory"
        end
      match result
      | let _: String => d.dispose()
      end
      result
    end

  fun _begin(
    d: _PairDirectory,
    spec: _CommittedCoordSpec,
    expected: _Bytes,
    images: _PairImages,
    max_entries: USize,
    max_bytes: USize)
    : (_OpeningPair | String)
  =>
    let bytes =
      match \exhaustive\ _ReadWorkerEpoch(d)
      | let err: String => return err
      | let data: _Bytes => data
      end
    let saved =
      match \exhaustive\ _PairEpochFile.decode(spec, bytes)
      | let err: String => return err
      | let found: _PairEpoch => found
      end
    let cluster =
      match \exhaustive\ saved
      | let unused: _UnusedPair => unused.cluster_id
      | let record: _EpochRecord => record.cluster_id
      end
    if not _DigestBytes.equal(cluster, expected) then
      return "checkpoint / storage / cluster ID mismatch"
    end
    match \exhaustive\ saved
    | let _: _UnusedPair =>
      if images.current or images.pending or images.prepared then
        return "checkpoint / storage / image before first session"
      end
    | let active: _EpochRecord =>
      if active.epoch == U64.max_value() then
        return "checkpoint / storage / pair epoch exhausted"
      end
      if images.pending and (spec.role is _CoordConnectorRole) and
        (active.min_peer_epoch != active.epoch)
      then
        return "checkpoint / storage / unconfirmed pending image"
      end
    end
    _OpeningPair._create(d, spec, saved, images, max_entries, max_bytes)
