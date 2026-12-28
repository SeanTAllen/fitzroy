use files = "files"

// Loading checks only the manifest. The referenced segments still need
// verification before the receiver can report its state to a worker.
class _LockedLedger
  let _directory: _LedgerDirectory
  let manifest: _LedgerManifest

  new _create(directory': _LedgerDirectory, manifest': _LedgerManifest) =>
    _directory = directory'
    manifest = manifest'

  fun ref dispose() => _directory.dispose()

primitive _LedgerStorage
  fun init(
    path: files.FilePath,
    gen: _ClusterIdGen = _CryptoClusterIdGen,
    ops: (_LedgerOps | None) = None)
    : (_Bytes | _StoreLocked | String)
  =>
    match \exhaustive\ _open(path, true, ops)
    | let err: (_StoreLocked | String) => err
    | (let directory: _LedgerDirectory, let stage: _ProvisionStage) =>
      let result = _provision(directory, stage, gen)
      directory.dispose()
      result
    end

  fun load(
    path: files.FilePath,
    expected: _Bytes,
    ops: (_LedgerOps | None) = None)
    : (_LockedLedger | _StoreLocked | String)
  =>
    match \exhaustive\ _load(path, expected, ops)
    | let err: (_StoreLocked | String) => err
    | (let d: _LedgerDirectory, let manifest: _LedgerManifest) =>
      _LockedLedger._create(d, manifest)
    end

  fun _load(
    path: files.FilePath,
    expected: _Bytes,
    ops: (_LedgerOps | None))
    : ((_LedgerDirectory, _LedgerManifest) | _StoreLocked | String)
  =>
    let directory =
      match \exhaustive\ _open(path, false, ops)
      | let err: (_StoreLocked | String) => return err
      | (let d: _LedgerDirectory, _) => d
      end
    match \exhaustive\ _LedgerManifestIO.read(directory)
    | let err: String =>
      directory.dispose()
      return err
    | let manifest: _LedgerManifest =>
      let id =
        match \exhaustive\ manifest
        | let fresh: _UnboundLedger => fresh.receiver
        | let state: _LedgerState => state.binding.receiver
        end
      if not _DigestBytes.equal(id, expected) then
        directory.dispose()
        return "receiver / storage / identity mismatch"
      end
      (directory, manifest)
    end

  fun _open(path: files.FilePath, provision: Bool, ops: (_LedgerOps | None))
    : ((_LedgerDirectory, _ProvisionStage) | _StoreLocked | String)
  =>
    match \exhaustive\ _StoreFiles.open(path, _LedgerNames, provision, ops)
    | let err: (_StoreLocked | String) => err
    | (let d: _LedgerDirectory, let stage: _ProvisionStage) => (d, stage)
    | (let d: _LedgerDirectory, let _: (_WorkerImages | _PairImages)) =>
      d.dispose()
      "receiver / storage / incompatible directory"
    end

  fun _provision(
    d: _LedgerDirectory,
    stage: _ProvisionStage,
    gen: _ClusterIdGen)
    : (_Bytes | String)
  =>
    let unbound =
      match \exhaustive\ stage
      | _ExistingLedger | _FinishLedger =>
        match \exhaustive\ _LedgerManifestIO.read(d)
        | let err: String => return err
        | let _: _LedgerState => return "receiver / storage / already bound"
        | let fresh: _UnboundLedger =>
          // A process can exit after rename or marker removal but
          // before it syncs the directory.
          match _StoreFiles.sync(d, "publish")
          | let failure: String => return failure
          end
          fresh
        end
      | _StartLedger | _ResumeLedger | _PublishLedger =>
        let fresh =
          try
            let id = gen()?
            d.io.after("generate")
            _UnboundLedger(id)?
          else return "receiver / storage / identity generation failed"
          end
        match _LedgerManifestIO.install(d, fresh)
        | let err: String => return err
        end
        fresh
      end
    match _StoreFiles.confirm(d, stage)
    | let err: String => return err
    end
    unbound.receiver
