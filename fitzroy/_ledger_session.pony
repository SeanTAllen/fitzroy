type _LedgerFailure is (_LedgerError | _LedgerClosed | String)
type _PersistedLedger is (_LedgerState | _LedgerError | String)

// Use genesis only when the worker verifies that it has no committed
// checkpoint. Preserve the original binding and session for every decision.
class val _WorkerDecision
  let binding: _LedgerBinding
  let session: U64
  let receipt: (_LedgerReceipt | None)
  // Only the output client checks this receipt against STATE. RESOLVE
  // carries only the selected head. The receiver rejects an abort if
  // the segment has moved.
  let discard: (_LedgerReceipt | None)

  new val genesis(
    binding': _LedgerBinding,
    session': U64,
    discard': (_LedgerReceipt | None) = None)
  =>
    discard = discard'
    binding = binding'
    session = session'
    receipt = None

  new val checkpoint(
    binding': _LedgerBinding,
    session': U64,
    receipt': _LedgerReceipt,
    discard': (_LedgerReceipt | None) = None)
  =>
    discard = discard'
    binding = binding'
    session = session'
    receipt = receipt'

primitive _FenceLedger
  fun apply(
    d: _LedgerDirectory,
    manifest: _LedgerManifest,
    owner: _LedgerBinding,
    session: U64)
    : _PersistedLedger
  =>
    let change =
      match \exhaustive\ manifest
      | let fresh: _UnboundLedger =>
        if not _DigestBytes.equal(owner.receiver, fresh.receiver) then
          return _LedgerMismatch
        end
        _RestoreLedger(owner, session, None, None)
      | let old: _LedgerState => old.reconnect(owner, session)
      end
    let state =
      match \exhaustive\ change
      | let next: _LedgerState => next
      | let err: _LedgerError => return err
      end
    match manifest
    | let previous: _LedgerState =>
      match _cleanup(d, previous)
      | let err: String => return err
      end
    end
    match _LedgerManifestIO.install(d, state, "fence-")
    | let err: String => err
    else state
    end

  fun _cleanup(d: _LedgerDirectory, old: _LedgerState): (String | None) =>
    match \exhaustive\ old.next
    | let _: _LedgerPrepared => return None
    | let aborted: _LedgerAborted =>
      let r = aborted.receipt
      match _remove(d, r.epoch, r.cp_id, "reclaim-aborted")
      | let err: String => return err
      end
    | None => None
    end
    // An aborted attempt uses its creation epoch. Scratch for the same
    // checkpoint uses the old fence.
    match _LedgerSuccessor(old.head)
    | let cp: U64 =>
      match _remove(d, old.fence, cp, "reclaim-scratch")
      | let err: String => return err
      end
      // Sync removals before replacing the fence that identifies scratch.
      _StoreFiles.sync(d, "reclaimed")
    end

  fun _remove(d: _LedgerDirectory, epoch: U64, cp: U64, point: String)
    : (String | None)
  =>
    let name = _LedgerNames.attempt(epoch, cp)
    let result =
      if d.io.fail(point) then "failed"
      else _StorageUtil.remove_regular(d.dir, d.fd, name)
      end
    match \exhaustive\ result
    | true => d.io.after(point)
    | false => None
    | let _: String => "receiver / " + point + " / " + cp.string() + " failed"
    end

class _FencedLedger
  var _dir: (_LedgerDirectory | None)
  let state: _LedgerState
  let _location: (_PreparedLocation | None)

  new _create(
    dir: _LedgerDirectory,
    state': _LedgerState,
    location: (_PreparedLocation | None))
  =>
    _dir = dir
    state = state'
    _location = location

  fun ref dispose() =>
    match _dir = None
    | let d: _LedgerDirectory => d.dispose()
    end

  fun ref reconcile(decision: _WorkerDecision)
    : (_ReadyLedger | _LedgerFailure)
  =>
    match \exhaustive\ _dir = None
    | None => _LedgerClosed
    | let d: _LedgerDirectory =>
      match \exhaustive\ _resolve(d, decision)
      | let current: _LedgerState => _ReadyLedger._create(d, current)
      | let err: (_LedgerError | String) =>
        d.dispose()
        err
      end
    end

  fun _resolve(d: _LedgerDirectory, decision: _WorkerDecision)
    : _PersistedLedger
  =>
    match \exhaustive\
      _LedgerRecovery(
        state, decision.binding, decision.session, decision.receipt)
    | let err: _LedgerError => err
    | _LedgerReady => state
    | let commit: _LedgerCommit =>
      match \exhaustive\ _location
      | let at: _PreparedLocation =>
        _PublishLedgerHead(d, state, decision.session, commit.receipt, at)
      | None => _LedgerDiverged
      end
    | let abort: _LedgerAbort =>
      // Moving the segment requires an earlier commit decision. A later
      // abort would contradict that decision even after another fence.
      if _location isnt _AtAttempt then return _LedgerDiverged end
      _PublishAbort(d, state, decision.session, abort.receipt)
    end
