primitive _PairResolution
  fun apply(d: _PairDirectory, listener: _RestoredListener box)
    : (_WorkerDecision | String)
  =>
    let epoch = listener.installed
    let saved = listener.saved
    let binding =
      try saved.spec.binding(epoch.cluster_id)?
      else return "checkpoint / invalid listener binding"
      end
    let extra: (_LedgerReceipt | None) =
      match \exhaustive\ listener.proposal.recover_msg.action
      | _ActionFresh | let _: _ActionRestoreCurrent => None
      | let _: _ActionRollForwardPrepared =>
        match promote(d, "recover-promote", "recover-promoted")
        | let err: String => return err
        end
        None
      | _ActionDiscardPreparedAndFresh
      | let _: _ActionDiscardPreparedAndRestoreCurrent =>
        try (saved.prepared as _PairProof).header as _LedgerReceipt
        else return "checkpoint / missing listener preparation"
        end
      end
    match \exhaustive\ listener.receipt
    | None => _WorkerDecision.genesis(binding, epoch.epoch, extra)
    | let r: _LedgerReceipt =>
      _WorkerDecision.checkpoint(binding, epoch.epoch, r, extra)
    end

  fun promote(d: _PairDirectory, rename: String, sync: String)
    : (String | None)
  =>
    if d.io.fail(rename) then
      return "checkpoint / storage / rename failed"
    end
    match _StorageUtil.rename_at(
      d.fd, d.dir.path.caps, _PairMarkers.prepared(), _PairMarkers.current())
    | let err: String => return err
    end
    d.io.after(rename)
    _StoreFiles.sync(d, sync)

  fun discard(d: _PairDirectory): (String | None) =>
    let err = "checkpoint / storage / remove preparation failed"
    if d.io.fail("recover-discard") then return err end
    match _StorageUtil.remove_regular(d.dir, d.fd, _PairMarkers.prepared())
    | true => d.io.after("recover-discard")
    else return err
    end
    _StoreFiles.sync(d, "recover-discarded")
