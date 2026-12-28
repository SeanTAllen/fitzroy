use files = "files"

class _ReservedWorker
  let binding: _LedgerBinding
  let session: U64
  let _dir: _OutputDirectory

  new _create(dir: _OutputDirectory, binding': _LedgerBinding, session': U64) =>
    _dir = dir
    binding = binding'
    session = session'

  fun ref dispose() => _dir.dispose()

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

  fun reserve(
    path: files.FilePath,
    spec: _CommittedSpec,
    expected_lineage: _Bytes,
    ops: (_LedgerOps | None) = None)
    : (_ReservedWorker | _StoreLocked | String)
  =>
    match \exhaustive\ _StoreFiles.open(path, _OutputNames, false, ops)
    | let err: (_StoreLocked | String) => err
    | (let d: _OutputDirectory, _) =>
      match \exhaustive\ _advance(d, spec, expected_lineage)
      | let owner: _ReservedWorker => owner
      | let err: String =>
        d.dispose()
        err
      end
    end

  fun _advance(
    d: _OutputDirectory,
    spec: _CommittedSpec,
    expected: _Bytes)
    : (_ReservedWorker | String)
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
    match _install(d, spec, next, "reserve-")
    | let err: String => err
    else _ReservedWorker._create(d, binding, next.epoch)
    end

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
