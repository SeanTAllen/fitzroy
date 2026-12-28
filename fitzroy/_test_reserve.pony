use files = "files"

primitive \nodoc\ _TestReserve
  fun apply(
    dir: files.FilePath,
    spec: _CommittedSpec,
    expected: _Bytes,
    ops: (_LedgerOps | None) = None)
    : (_ReservedWorker | _StoreLocked | String) ?
  =>
    match \exhaustive\ _CommittedStorage.open(dir, spec, expected, ops)
    | let err: (_StoreLocked | String) => err
    | let opening: _OpeningWorker =>
      var turns: USize = 0
      while turns < 256 do
        match \exhaustive\ opening.step()
        | _StepProgress => turns = turns + 1
        | let result: (_ReservedWorker | String) => return result
        end
      end
      opening.dispose()
      error
    end
