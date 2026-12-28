// Test observers run during storage operations and worker confirmation.
// They must not advance or dispose the owner. Cancel between steps.
interface ref _LedgerOps is _LockObserver
  fun ref fail(point: String): Bool
  fun ref after(point: String)

class _LedgerIO is _LockObserver
  let _ops: (_LedgerOps | None)
  let _prefix: String

  new create(ops: (_LedgerOps | None), prefix: String = "") =>
    _ops = ops
    _prefix = prefix

  fun ref attempt_writer(fd: _OwnedFD): (_RawWriter | None) =>
    match _ops
    | let test: _AttemptObserver => test.attempt_writer(fd)
    end

  fun ref worker_input(fd: _OwnedFD): _ImageInput =>
    let input = _FileImageInput(fd)
    match _ops
    | let observer: _RecoveryObserver => observer.worker_input(fd, input)
    else input
    end

  fun _name(point: String): String =>
    if _prefix.size() == 0 then point else _prefix + point end

  fun ref scoped(prefix: String): _LedgerIO =>
    if (_ops is None) or (prefix.size() == 0) then this
    else _LedgerIO(_ops, prefix)
    end

  fun ref fail(point: String): Bool =>
    match _ops
    | let ops: _LedgerOps => ops.fail(_name(point))
    else false
    end

  fun ref after(point: String) =>
    match _ops
    | let ops: _LedgerOps => ops.after(_name(point))
    end

  fun ref fail_unlock(): Bool =>
    match _ops
    | let ops: _LedgerOps => ops.fail_unlock()
    else false
    end
