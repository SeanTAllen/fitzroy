// An opening owns the lock until it fails, the caller cancels it or it
// hands the worker to the caller. The caller can cancel between steps.
class _OpeningWorker
  var _dir: (_OutputDirectory | None)
  let _spec: _CommittedSpec
  let _binding: _LedgerBinding
  let _next: _WorkerEpoch
  let _pending: Bool
  let _current: (_WorkerImageRead | None)

  new _create(
    d: _OutputDirectory,
    spec: _CommittedSpec,
    binding: _LedgerBinding,
    next: _WorkerEpoch,
    pending: Bool,
    current: (_WorkerImageRead | None))
  =>
    _dir = d
    _spec = spec
    _binding = binding
    _next = next
    _pending = pending
    _current = current

  fun ref dispose(): (String | None) =>
    match (_dir = None)
    | let d: _OutputDirectory =>
      let err =
        match _current
        | let work: _WorkerImageRead =>
          work.restore.abort()
          work.close(d.io)
        end
      d.dispose()
      err
    end

  fun ref step(): (_StepProgress | _ReservedWorker | String) =>
    let d =
      match (_dir = None)
      | let active: _OutputDirectory => active
      else return "checkpoint / storage / opening closed"
      end
    match \exhaustive\ _current
    | None => _finish(d, _spec.replay.bind(), None)
    | let work: _WorkerImageRead =>
      match \exhaustive\ work.restore.step()
      | _StepProgress =>
        _dir = d
        d.io.after("recover-step")
        _StepProgress
      | let err: String =>
        let failure = work.close(d.io)
        d.dispose()
        match failure
        | let reason: String => reason
        else err
        end
      | (let driver: _Driver iso, let receipt: _LedgerReceipt) =>
        match work.close(d.io)
        | let err: String =>
          d.dispose()
          err
        else _finish(d, consume driver, receipt)
        end
      end
    end

  fun ref _finish(
    d: _OutputDirectory,
    driver: _Driver iso,
    receipt: (_LedgerReceipt | None))
    : (_ReservedWorker | String)
  =>
    match _reserve(d)
    | let err: String =>
      d.dispose()
      return err
    end
    let decision =
      match \exhaustive\ receipt
      | None => _WorkerDecision.genesis(_binding, _next.epoch)
      | let r: _LedgerReceipt =>
        _WorkerDecision.checkpoint(_binding, _next.epoch, r)
      end
    _ReservedWorker._create(d, _spec, consume driver, decision)

  fun _reserve(d: _OutputDirectory): (String | None) =>
    if _pending then
      let err = "checkpoint / storage / remove pending failed"
      if d.io.fail("recover-clean") then return err end
      match _StorageUtil.remove_regular(d.dir, d.fd, _OutputNames.pending())
      | true => d.io.after("recover-clean")
      else return err
      end
    end
    // A crash can leave no pending file after a rename or removal and
    // before the directory sync. Confirm that change even on a retry.
    match _StoreFiles.sync(d, "recover-sync")
    | let err: String => return err
    end
    _CommittedStorage._install(d, _spec, _next, "reserve-")
