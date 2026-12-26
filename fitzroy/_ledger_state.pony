// Before it acknowledges a state change, the owner must atomically replace
// the manifest and sync the directory.
class val _LedgerState
  let binding: _LedgerBinding
  let fence: U64
  let head: (_LedgerReceipt | None)
  let next: _LedgerNext

  new val _create(
    binding': _LedgerBinding,
    fence': U64,
    head': (_LedgerReceipt | None),
    next': _LedgerNext)
  =>
    binding = binding'
    fence = fence'
    head = head'
    next = next'

  fun val reconnect(owner: _LedgerBinding, session: U64): _LedgerChange =>
    if not binding.matches(owner) then return _LedgerMismatch end
    if session <= fence then return _LedgerStale end
    _LedgerState._create(binding, session, head, next)

  fun val prepare(session: U64, r: _LedgerReceipt): _LedgerChange =>
    if (session != fence) or (r.epoch != session) then return _LedgerStale end
    if not binding.matches(r.binding) then return _LedgerMismatch end
    if not r.valid() then return _LedgerInvalid end
    match \exhaustive\ next
    | let p: _LedgerPrepared =>
      if p.receipt.matches(r) then return this end
      return _LedgerConflict
    | let _: _LedgerAborted | None => None
    end
    match head
    | let h: _LedgerReceipt if
      (h.cp_id == U64.max_value()) or (h.position == U64.max_value()) =>
      return _LedgerExhausted
    end
    if not r.follows(head) then return _LedgerConflict end
    _LedgerState._create(binding, fence, head, _LedgerPrepared(r))

  fun val commit(session: U64, r: _LedgerReceipt): _LedgerChange =>
    if session != fence then return _LedgerStale end
    if not binding.matches(r.binding) then return _LedgerMismatch end
    match \exhaustive\ next
    | let p: _LedgerPrepared =>
      if p.receipt.matches(r) then
        return _LedgerState._create(binding, fence, r, None)
      end
    | None =>
      match head
      | let h: _LedgerReceipt if h.matches(r) => return this
      end
    | let _: _LedgerAborted => None
    end
    _LedgerConflict

  fun val abort(session: U64, r: _LedgerReceipt): _LedgerChange =>
    if (session != fence) or (r.epoch >= session) then return _LedgerStale end
    if not binding.matches(r.binding) then return _LedgerMismatch end
    match \exhaustive\ next
    | let p: _LedgerPrepared =>
      if p.receipt.matches(r) then
        return _LedgerState._create(binding, fence, head, _LedgerAborted(r))
      end
    | let a: _LedgerAborted =>
      if a.receipt.matches(r) then return this end
    | None => None
    end
    _LedgerConflict

primitive _LedgerReady

class val _LedgerCommit
  let receipt: _LedgerReceipt

  new val create(receipt': _LedgerReceipt) => receipt = receipt'

class val _LedgerAbort
  let receipt: _LedgerReceipt

  new val create(receipt': _LedgerReceipt) => receipt = receipt'

type _LedgerAction is (_LedgerReady | _LedgerCommit | _LedgerAbort)

primitive _SameHead
  fun apply(a: (_LedgerReceipt | None), b: (_LedgerReceipt | None)): Bool =>
    match (a, b)
    | (None, None) => true
    | (let l: _LedgerReceipt, let r: _LedgerReceipt) => l.matches(r)
    else false
    end

primitive _LedgerRecovery
  fun apply(
    state: _LedgerState,
    owner: _LedgerBinding,
    session: U64,
    decision: (_LedgerReceipt | None))
    : (_LedgerAction | _LedgerError)
  =>
    if state.fence != session then return _LedgerStale end
    if not state.binding.matches(owner) then return _LedgerMismatch end
    match decision
    | let d: _LedgerReceipt =>
      if not owner.matches(d.binding) then return _LedgerMismatch end
      if not d.valid() then return _LedgerInvalid end
      if d.epoch >= session then return _LedgerStale end
    end
    match state.head
    | let h: _LedgerReceipt if h.epoch >= session => return _LedgerStale
    end
    let agreed = _SameHead(state.head, decision)
    match \exhaustive\ state.next
    | let p: _LedgerPrepared =>
      if p.receipt.epoch >= session then return _LedgerStale end
      if agreed then return _LedgerAbort(p.receipt) end
      match decision
      | let d: _LedgerReceipt if p.receipt.matches(d) =>
        return _LedgerCommit(p.receipt)
      end
    | let _: _LedgerAborted | None =>
      if agreed then return _LedgerReady end
    end
    _LedgerDiverged
