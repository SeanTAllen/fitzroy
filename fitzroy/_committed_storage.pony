use files = "files"

primitive _CommittedStorage
  fun init(
    path: files.FilePath,
    spec: _CommittedSpec,
    gen: _ClusterIdGen = _CryptoClusterIdGen,
    ops: (_LedgerOps | None) = None)
    : (_Bytes | _StoreLocked | String)
  =>
    match \exhaustive\ _StoreFiles.open(path, _OutputNames, true, ops)
    | let err: (_StoreLocked | String) => err
    | (let d: _OutputDirectory, let _: _WorkerImages) =>
      d.dispose()
      "checkpoint / storage / incompatible directory"
    | (let d: _OutputDirectory, let stage: _ProvisionStage) =>
      let result = _provision(d, stage, spec, gen)
      d.dispose()
      result
    end

  fun _provision(
    d: _OutputDirectory,
    stage: _ProvisionStage,
    spec: _CommittedSpec,
    gen: _ClusterIdGen)
    : (_Bytes | String)
  =>
    let record =
      match \exhaustive\ stage
      | _ExistingLedger | _FinishLedger =>
        match \exhaustive\ _read(d, spec)
        | let err: String => return err
        | let saved: _WorkerEpoch =>
          if saved.epoch != 0 then
            return "checkpoint / storage / output already in use"
          end
          // Initialization can stop after the epoch rename or marker
          // removal and before the directory sync.
          match _StoreFiles.sync(d, "publish")
          | let failure: String => return failure
          end
          saved
        end
      | _StartLedger | _ResumeLedger | _PublishLedger =>
        let fresh =
          try _WorkerEpoch(gen()?, 0)?
          else return "checkpoint / storage / identity generation failed"
          end
        d.io.after("generate")
        match _install(d, spec, fresh, "init-")
        | let failure: String => return failure
        end
        fresh
      end
    match _StoreFiles.confirm(d, stage)
    | let err: String => return err
    end
    record.lineage

  fun open(
    path: files.FilePath,
    spec: _CommittedSpec,
    expected_lineage: _Bytes,
    ops: (_LedgerOps | None) = None,
    max_entries: USize = 64,
    max_bytes: USize = 262_144)
    : (_OpeningWorker | _StoreLocked | String)
  =>
    if (max_entries == 0) or (max_bytes == 0) then
      return "checkpoint / read / invalid budget"
    end
    match \exhaustive\ _StoreFiles.open(path, _OutputNames, false, ops)
    | let err: (_StoreLocked | String) => err
    | (let d: _OutputDirectory, let _: _ProvisionStage) =>
      d.dispose()
      "checkpoint / storage / incompatible directory"
    | (let d: _OutputDirectory, let images: _WorkerImages) =>
      let result =
        _begin(d, spec, expected_lineage, images, max_entries, max_bytes)
      match result
      | let _: String => d.dispose()
      end
      result
    end

  fun _begin(
    d: _OutputDirectory,
    spec: _CommittedSpec,
    expected: _Bytes,
    images: _WorkerImages,
    max_entries: USize,
    max_bytes: USize)
    : (_OpeningWorker | String)
  =>
    let saved =
      match \exhaustive\ _read(d, spec)
      | let err: String => return err
      | let record: _WorkerEpoch => record
      end
    // Two directories can describe the same job. Check the independently
    // retained lineage before replacing even the temporary file.
    if not _DigestBytes.equal(saved.lineage, expected) then
      return "checkpoint / storage / output lineage mismatch"
    end
    let binding =
      try spec.binding(saved.lineage)?
      else return "checkpoint / storage / invalid output binding"
      end
    let next =
      try _WorkerEpoch(saved.lineage, saved.epoch +? 1)?
      else return "checkpoint / storage / output epoch exhausted"
      end
    if (saved.epoch == 0) and (images.current or images.pending) then
      return "checkpoint / storage / image before first session"
    end
    let current =
      if images.current then
        match \exhaustive\
          _ReadCurrent(d, spec, saved, max_entries, max_bytes)
        | let err: String => return err
        | let read: _WorkerImageRead => read
        end
      end
    _OpeningWorker._create(d, spec, binding, next, images.pending, current)

  fun _install(
    d: _OutputDirectory,
    spec: _CommittedSpec,
    record: _WorkerEpoch,
    prefix: String)
    : (String | None)
  =>
    match \exhaustive\ _WorkerEpochFile.encode(spec, record)
    | let err: String => err
    | let bytes: _Bytes => _StoreFiles.install(d, bytes, d.io.scoped(prefix))
    end

  fun _read(d: _OutputDirectory, spec: _CommittedSpec)
    : (_WorkerEpoch | String)
  =>
    let io = d.io
    let name = _OutputNames.manifest()
    if io.fail("open") then return _read_error() end
    let fd =
      match \exhaustive\ _StorageUtil.open_regular_readonly(d.dir, d.fd, name)
      | let err: String => return err
      | let file: _OwnedFD => file
      end
    let result = _read_bytes(_FileImageInput(fd, 1), io)
    if (not fd.close_checked()) or io.fail("read-close") then
      return "checkpoint / storage / output epoch close failed"
    end
    match \exhaustive\ result
    | let data: _Bytes => _WorkerEpochFile.decode(spec, data)
    | let err: String => err
    end

  fun _read_bytes(input: _ImageInput, io: _LedgerIO): (_Bytes | String) =>
    if io.fail("read") then return _read_error() end
    match \exhaustive\ _ExactRead(input, _WorkerEpochFile.size())
    | _ImageInvalid => _WorkerEpochFile.invalid()
    | _ImageIOError => _read_error()
    | let data: _Bytes =>
      if io.fail("eof") then return _read_error() end
      match \exhaustive\ _ExactRead.eof(input)
      | _ImageInvalid => _WorkerEpochFile.invalid()
      | _ImageIOError => _read_error()
      | None => data
      end
    end

  fun _read_error(): String => "checkpoint / storage / output epoch read failed"
