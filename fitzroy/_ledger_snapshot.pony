use files = "files"

class val _SnapshotHeader
  let receiver: _Bytes
  let binding: (_LedgerBinding | None)
  let position: U64
  let terminal: Bool

  new val _create(manifest: _LedgerManifest) =>
    match \exhaustive\ manifest
    | let fresh: _UnboundLedger =>
      receiver = fresh.receiver
      binding = None
      position = 0
      terminal = false
    | let state: _LedgerState =>
      receiver = state.binding.receiver
      binding = state.binding
      match state.head
      | let head: _LedgerReceipt =>
        position = head.position
        terminal = head.terminal()
      else
        position = 0
        terminal = false
      end
    end

primitive _SnapshotEnd

type _SnapshotResult is
  ( _StepProgress
  | _SnapshotHeader
  | _SnapshotInterval
  | _ProvisionalRecord
  | _SnapshotEnd
  | _LedgerClosed
  | String )

class _PinnedManifest
  let dir: _LedgerDirectory
  let fd: _OwnedFD

  new create(dir': _LedgerDirectory, fd': _OwnedFD) =>
    dir = dir'
    fd = fd'

class _VerifyingPrefix
  let dir: _LedgerDirectory
  let manifest: _LedgerManifest
  embed verifier: _PrefixVerifier

  new create(dir': _LedgerDirectory, manifest': _LedgerManifest) =>
    dir = dir'
    manifest = manifest'
    verifier = _PrefixVerifier(dir, manifest)

class _ReplayingPrefix
  let dir: _LedgerDirectory
  embed scan: _PrefixScan

  new create(verified: _VerifyingPrefix) =>
    dir = verified.dir
    scan = _PrefixScan(dir, verified.manifest, true)

type _SnapshotPhase is
  (None | _PinnedManifest | _VerifyingPrefix | _ReplayingPrefix | _LedgerClosed)

// Each pull processes at most one header, record or trailer in sequence.
// Replay also previews the trailer on the header pull.
// All output remains provisional until the consumer receives _SnapshotEnd.
class _LedgerSnapshot
  let _path: files.FilePath
  embed _io: _LedgerIO
  var _phase: _SnapshotPhase = None

  new create(path: files.FilePath, ops: (_LedgerOps | None) = None) =>
    _path = path
    _io = _LedgerIO(ops)

  fun ref step(): _SnapshotResult =>
    let result =
      match \exhaustive\ _phase
      | None => _capture()
      | let pin: _PinnedManifest => _read(pin)
      | let verify: _VerifyingPrefix => _verify(verify)
      | let replay: _ReplayingPrefix =>
        match \exhaustive\ replay.scan.step()
        | _StepDone => _SnapshotEnd
        | _LedgerClosed => "receiver / replay / scan closed"
        | let event: _SnapshotResult => event
        end
      | _LedgerClosed => return _LedgerClosed
      end
    match result
    | _SnapshotEnd | let _: String => dispose()
    end
    result

  fun ref dispose() =>
    match \exhaustive\ _phase = _LedgerClosed
    | let pin: _PinnedManifest =>
      if pin.fd.fd() >= 0 then
        pin.fd.dispose()
        _io.after("manifest-close")
      end
      pin.dir.dispose()
    | let verify: _VerifyingPrefix =>
      verify.verifier.dispose()
      verify.dir.dispose()
    | let replay: _ReplayingPrefix =>
      replay.scan.dispose()
      replay.dir.dispose()
    | None | _LedgerClosed => None
    end

  fun ref _capture(): (_StepProgress | String) =>
    if not _StorageUtil.can_read_directory(_path.caps) then
      return "receiver / snapshot / missing file capabilities"
    end
    let dir =
      match \exhaustive\ _StorageUtil.open_directory(_path)
      | let _: String => return "receiver / snapshot / directory open failed"
      | (let d: files.Directory, let raw: _OwnedFD) =>
        _LedgerDirectory._create(_LedgerNames, d, raw, _io)
      end
    match \exhaustive\ _pin(dir)
    | let err: String =>
      dir.dispose()
      err
    | let fd: _OwnedFD =>
      _phase = _PinnedManifest(dir, fd)
      _io.after("manifest-open")
      _StepProgress
    end

  fun ref _pin(dir: _LedgerDirectory): (_OwnedFD | String) =>
    match dir.check_snapshot()
    | let err: String => return err
    end
    let name = _LedgerNames.manifest()
    let info_result =
      if _io.fail("manifest-stat") then _StatError
      else _StorageUtil.stat_at(dir.dir, name)
      end
    match info_result
    | let info: files.FileInfo if _StorageUtil.is_regular(info) => None
    | _StatError => return "receiver / snapshot / manifest stat failed"
    else return "receiver / snapshot / invalid manifest file"
    end
    // A publisher can replace the manifest between stat and open. The open
    // descriptor selects one revision even if the name changes again.
    _io.after("manifest-stat")
    let failure = "receiver / snapshot / manifest open failed"
    if _io.fail("open") then return failure end
    match \exhaustive\ _StorageUtil.open_readonly(dir.dir, dir.fd, name)
    | let _: String => failure
    | let fd: _OwnedFD => fd
    end

  fun ref _read(pin: _PinnedManifest): (_StepProgress | String) =>
    let result = _LedgerManifestIO.read_open(pin.fd, _io)
    _io.after("manifest-close")
    match \exhaustive\ result
    | let err: String => err
    | let manifest: _LedgerManifest =>
      match manifest
      | let s: _LedgerState if s.head isnt None =>
        if not _path.caps(files.FileSeek) then
          return "receiver / snapshot / missing seek permission"
        end
      end
      _phase = _VerifyingPrefix(pin.dir, manifest)
      _StepProgress
    end

  fun ref _verify(verify: _VerifyingPrefix)
    : (_StepProgress | _SnapshotHeader | String)
  =>
    match \exhaustive\ verify.verifier.step()
    | _StepDone =>
      _phase = _ReplayingPrefix(verify)
      _SnapshotHeader._create(verify.manifest)
    | _LedgerClosed => "receiver / verify / scan closed"
    | let other: (_StepProgress | String) => other
    end
