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
    match \exhaustive\ _StorageUtil.reserve(path)
    | _StoreLocked => _StoreLocked
    | let _: String => "receiver / storage / directory reservation failed"
    | (let dir: files.Directory, let fd: _OwnedFD) =>
      let directory = _LedgerDirectory._create(dir, fd, _LedgerIO(ops))
      match \exhaustive\ directory._claim(provision)
      | let stage: _ProvisionStage => (directory, stage)
      | let err: (_StoreLocked | String) =>
        directory.dispose()
        err
      end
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
          match _LedgerManifestIO.sync(d, "publish")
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
    if stage isnt _ExistingLedger then
      if d.io.fail("remove") then return _remove_error() end
      match _StorageUtil.remove_regular(d.dir, d.fd, _LedgerNames.marker())
      | true => d.io.after("remove")
      else return _remove_error()
      end
      match _LedgerManifestIO.sync(d, "confirm")
      | let err: String => return err
      end
    end
    unbound.receiver

  fun _remove_error(): String => "receiver / storage / marker removal failed"
