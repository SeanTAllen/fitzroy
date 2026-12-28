primitive _PairEpochWrite
  fun closed(): String => "checkpoint / storage / pair already closed"

  fun begin(
    d: _PairDirectory,
    saved: _VerifiedPairStore box,
    epoch: U64,
    floor: U64,
    phase: String)
    : (_EpochRecord | String)
  =>
    match _clean(d, saved.pending)
    | let err: String =>
      d.dispose()
      return err
    end
    install(d, saved, epoch, floor, phase)

  fun _clean(d: _PairDirectory, pending: Bool): (String | None) =>
    if pending then
      let err = "checkpoint / storage / remove pending failed"
      if d.io.fail("recover-clean") then return err end
      match _StorageUtil.remove_regular(d.dir, d.fd, _PairMarkers.pending())
      | true => d.io.after("recover-clean")
      else return err
      end
    end
    // A retry can find the name gone before its directory was synced.
    _StoreFiles.sync(d, "recover-sync")

  fun install(
    d: _PairDirectory,
    saved: _VerifiedPairStore box,
    epoch: U64,
    floor: U64,
    phase: String)
    : (_EpochRecord | String)
  =>
    let spec = saved.spec
    let r =
      _EpochRecord(spec.role, saved.cluster(), epoch, floor, spec.spec_digest)
    let result =
      match \exhaustive\ _PairEpochFile.encode(r)
      | let err: String => err
      | let data: _Bytes => _StoreFiles.install(d, data, d.io.scoped(phase))
      end
    match result
    | let failure: String =>
      d.dispose()
      failure
    else r
    end

class _ReservedPair
  var _dir: (_PairDirectory | None)
  let saved: _VerifiedPairStore
  let installed: _EpochRecord
  let message: _PairProposal

  new _create(
    d: _PairDirectory,
    saved': _VerifiedPairStore,
    record: _EpochRecord,
    proposal: _PairProposal)
  =>
    _dir = d
    saved = saved'
    installed = record
    message = proposal

  fun ref dispose() =>
    match (_dir = None)
    | let d: _PairDirectory => d.dispose()
    end

  fun ref confirm(ready: _PairReady): (_ConfirmedPair | String) =>
    let d =
      match (_dir = None)
      | let dir: _PairDirectory => dir
      else return _PairEpochWrite.closed()
      end
    if not message.matches(ready.accepted) then
      d.dispose()
      return "checkpoint / adoption mismatch"
    end
    let active = installed.epoch
    match \exhaustive\
      _PairEpochWrite.install(d, saved, active, active, "confirm-")
    | let err: String => err
    | let r: _EpochRecord => _ConfirmedPair._create(d, saved, r, message)
    end

class _ConfirmedPair
  var _dir: (_PairDirectory | None)
  let saved: _VerifiedPairStore
  let installed: _EpochRecord
  let message: _PairProposal

  new _create(
    d: _PairDirectory,
    saved': _VerifiedPairStore,
    record: _EpochRecord,
    proposal: _PairProposal)
  =>
    _dir = d
    saved = saved'
    installed = record
    message = proposal

  fun ref dispose() =>
    match (_dir = None)
    | let d: _PairDirectory => d.dispose()
    end

  fun ref activate(max_entries: USize = 64, max_bytes: USize = 262_144)
    : (_ActivatingPair | String)
  =>
    match (_dir = None)
    | let d: _PairDirectory =>
      _PairActivation(d, saved, installed, message, max_entries, max_bytes)
    else _PairEpochWrite.closed()
    end

class _AdoptedPair
  var _dir: (_PairDirectory | None)
  let saved: _VerifiedPairStore
  let installed: _EpochRecord
  let ready: _PairReady

  new _create(
    d: _PairDirectory,
    saved': _VerifiedPairStore,
    record: _EpochRecord,
    ready': _PairReady)
  =>
    _dir = d
    saved = saved'
    installed = record
    ready = ready'

  fun ref dispose() =>
    match (_dir = None)
    | let d: _PairDirectory => d.dispose()
    end

  fun ref activate(max_entries: USize = 64, max_bytes: USize = 262_144)
    : (_ActivatingPair | String)
  =>
    match (_dir = None)
    | let d: _PairDirectory =>
      _PairActivation(
        d, saved, installed, ready.accepted, max_entries, max_bytes)
    else _PairEpochWrite.closed()
    end
