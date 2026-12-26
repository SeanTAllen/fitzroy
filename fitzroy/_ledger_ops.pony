// Test observers run inside a storage operation. They must not advance
// or dispose its owner. Cancellation belongs between steps.
interface ref _LedgerOps is _LockObserver
  fun ref fail(point: String): Bool
  fun ref after(point: String)

class _LedgerIO is _LockObserver
  let _ops: (_LedgerOps | None)

  new create(ops: (_LedgerOps | None)) => _ops = ops

  fun ref fail(point: String): Bool =>
    match _ops
    | let ops: _LedgerOps => ops.fail(point)
    else false
    end

  fun ref after(point: String) =>
    match _ops
    | let ops: _LedgerOps => ops.after(point)
    end

  fun ref fail_unlock(): Bool =>
    match _ops
    | let ops: _LedgerOps => ops.fail_unlock()
    else false
    end
