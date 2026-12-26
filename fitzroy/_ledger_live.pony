type _LiveFailure is (_LedgerFailure | _SegmentError)

// Sequence numbers restart at one. Keep the original request identity
// with each record so a late first record cannot enter another interval.
class val _LedgerRequest
  let binding: _LedgerBinding
  let session: U64
  let cp_id: U64

  new val create(binding': _LedgerBinding, session': U64, cp_id': U64) =>
    binding = binding'
    session = session'
    cp_id = cp_id'

  fun owner(state: _LedgerState): (_LedgerError | None) =>
    if session != state.fence then return _LedgerStale end
    if (binding isnt state.binding) and (not state.binding.matches(binding))
    then
      return _LedgerMismatch
    end

  fun check(state: _LedgerState, cp: U64): (_LedgerError | None) =>
    match owner(state)
    | let err: _LedgerError => err
    else
      if cp_id != cp then _LedgerConflict end
    end

// Only an explicit worker decision authorizes publication. A matching
// receipt in the receiver's prepare vote carries no such authority.
class val _LiveCommit
  let request: _LedgerRequest
  let receipt: _LedgerReceipt

  new val create(request': _LedgerRequest, receipt': _LedgerReceipt) =>
    request = request'
    receipt = receipt'

  fun check(state: _LedgerState, expected: _LedgerReceipt)
    : (_LedgerError | None)
  =>
    match request.check(state, expected.cp_id)
    | let err: _LedgerError => return err
    end
    // Recovery may confirm an older epoch. Live replies belong exclusively
    // to attempts that started in the current session.
    if receipt.epoch != request.session then return _LedgerStale end
    if not receipt.matches(expected) then return _LedgerConflict end

class _ReadyLedger
  var _dir: (_LedgerDirectory | None)
  let state: _LedgerState

  new _create(dir: _LedgerDirectory, state': _LedgerState) =>
    _dir = dir
    state = state'

  fun ref dispose() =>
    match _dir = None
    | let d: _LedgerDirectory => d.dispose()
    end

  fun ref begin(request: _LedgerRequest, quota: U64)
    : (_WritingLedger | _LiveFailure)
  =>
    match \exhaustive\ _dir = None
    | None => _LedgerClosed
    | let d: _LedgerDirectory =>
      match \exhaustive\ _BeginAttempt(d, state, request, quota)
      | let writer: _WritingLedger => writer
      | let err: _LiveFailure =>
        d.dispose()
        err
      end
    end

  fun ref repeat_commit(decision: _LiveCommit)
    : (_LedgerReceipt | _LedgerFailure)
  =>
    if _dir is None then return _LedgerClosed end
    match \exhaustive\ _repeat(decision)
    | let r: _LedgerReceipt => r
    | let err: _LedgerError =>
      dispose()
      err
    end

  fun _repeat(decision: _LiveCommit): (_LedgerReceipt | _LedgerError) =>
    let r =
      match \exhaustive\ state.head
      | None => return _LedgerConflict
      | let head: _LedgerReceipt => head
      end
    match decision.check(state, r)
    | let err: _LedgerError => return err
    end
    match \exhaustive\ state.commit(decision.request.session, decision.receipt)
    | let err: _LedgerError => err
    | let next: _LedgerState =>
      if next is state then r else _LedgerConflict end
    end

class _PreparedLedger
  var _dir: (_LedgerDirectory | None)
  let _state: _LedgerState
  let receipt: _LedgerReceipt

  new _create(dir: _LedgerDirectory, state: _LedgerState, r: _LedgerReceipt) =>
    _dir = dir
    _state = state
    receipt = r

  fun ref dispose() =>
    match _dir = None
    | let d: _LedgerDirectory => d.dispose()
    end

  fun ref repeat_prepare(request: _LedgerRequest, worker: _LedgerReceipt)
    : (_LedgerReceipt | _LedgerFailure)
  =>
    if _dir is None then return _LedgerClosed end
    let result =
      match request.check(_state, receipt.cp_id)
      | let err: _LedgerError => err
      else _state.prepare(request.session, worker)
      end
    match \exhaustive\ result
    | let next: _LedgerState =>
      if next is _state then return receipt end
      dispose()
      _LedgerConflict
    | let err: _LedgerError =>
      dispose()
      err
    end

  fun ref commit(decision: _LiveCommit): (_ReadyLedger | _LedgerFailure) =>
    match \exhaustive\ _dir = None
    | None => _LedgerClosed
    | let d: _LedgerDirectory =>
      match decision.check(_state, receipt)
      | let err: _LedgerError =>
        d.dispose()
        return err
      end
      let epoch = decision.request.session
      match \exhaustive\
        _PublishLedgerHead(d, _state, epoch, receipt, _AtAttempt)
      | let next: _LedgerState => _ReadyLedger._create(d, next)
      | let err: (_LedgerError | String) =>
        d.dispose()
        err
      end
    end
