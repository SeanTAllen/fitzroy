use files = "files"

primitive _CheckDestination
  fun apply(d: _LedgerDirectory, name: String, point: String, step: String)
    : (String | None)
  =>
    let dest =
      if d.io.fail(point) then _StatError
      else _StorageUtil.stat_at(d.dir, name)
      end
    match \exhaustive\ dest
    | _StatMissing => None
    | _StatError => step + "stat failed"
    | let _: files.FileInfo => step + "destination exists"
    end

primitive _PublishLedgerHead
  fun apply(
    d: _LedgerDirectory,
    state: _LedgerState,
    session: U64,
    receipt: _LedgerReceipt,
    location: _PreparedLocation)
    : _PersistedLedger
  =>
    let next =
      match \exhaustive\ state.commit(session, receipt)
      | let err: _LedgerError => return err
      | let changed: _LedgerState => changed
      end
    if next is state then return state end
    match \exhaustive\ location
    | _AtAttempt =>
      match _promote(d, receipt)
      | let err: String => return err
      end
    | _Promoted =>
      // The opener already checked this file and synced the directory.
      None
    end
    match _LedgerManifestIO.install(d, next, "head-")
    | let err: String =>
      err + " (publish head for checkpoint " + receipt.cp_id.string() + ")"
    else next
    end

  fun _promote(d: _LedgerDirectory, r: _LedgerReceipt): (String | None) =>
    let attempt = _LedgerNames.attempt(r.epoch, r.cp_id)
    let name = _LedgerNames.committed(r.cp_id)
    let step: String = "receiver / promote / " + r.cp_id.string() + " / "
    // renameat can replace an existing file. The receiver holds the writer
    // lock across both the absence check and the rename.
    match _CheckDestination(d, name, "promotion-stat", step)
    | let err: String => return err
    end
    let failure: String = step + "rename failed"
    let result =
      if d.io.fail("promote") then failure
      else _StorageUtil.rename_at(d.fd, d.dir.path.caps, attempt, name)
      end
    match result
    | let _: String => return failure
    end
    d.io.after("promote")
    match _LedgerManifestIO.sync(d, "promoted")
    | let _: String => step + "directory sync failed"
    end

primitive _PublishAbort
  fun apply(
    d: _LedgerDirectory,
    state: _LedgerState,
    session: U64,
    receipt: _LedgerReceipt)
    : _PersistedLedger
  =>
    let next =
      match \exhaustive\ state.abort(session, receipt)
      | let err: _LedgerError => return err
      | let changed: _LedgerState => changed
      end
    if next is state then return state end
    match _LedgerManifestIO.install(d, next, "abort-")
    | let err: String => return err
    end
    // Until the abort is durable a restart must still find the preparation.
    let name = _LedgerNames.attempt(receipt.epoch, receipt.cp_id)
    let result =
      if d.io.fail("drop-attempt") then "failed"
      else _StorageUtil.remove_regular(d.dir, d.fd, name)
      end
    match \exhaustive\ result
    | true => d.io.after("drop-attempt")
    | false | let _: String =>
      return "receiver / abort / " + receipt.cp_id.string() + " / remove failed"
    end
    match _LedgerManifestIO.sync(d, "dropped")
    | let err: String => err
    else next
    end
