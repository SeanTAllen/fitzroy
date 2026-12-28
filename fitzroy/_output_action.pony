class val _OutputOffer
  let chunks: Array[ByteSeq] val

  new val create(chunks': Array[ByteSeq] val) => chunks = chunks'

class val _OutputReady
  let state: _LedgerState
  let quota: U64
  let _can_advance: Bool
  let startup: (_WorkerDecision | None)

  new val create(
    state': _LedgerState,
    quota': U64,
    startup': (_WorkerDecision | None) = None)
  =>
    startup = startup'
    state = state'
    quota = quota'
    _can_advance =
      (state.fence != U64.max_value()) and
        (_Segment._check_head(state.binding, state.head) is None)

  fun position(): U64 =>
    match \exhaustive\ state.head
    | let h: _LedgerReceipt => h.position
    | None => 0
    end

  fun matches(
    owner: _WorkerDecision,
    head: (_LedgerReceipt | None),
    expected: U64)
    : Bool
  =>
    (state.fence == owner.session) and state.binding.matches(owner.binding) and
      (state.next is None) and _SameHead(state.head, head) and
      (position() == expected)

  // A final session can resolve a previous attempt and drain. Starting
  // another attempt would require a higher fence to recover it.
  fun can_advance(): Bool => _can_advance

primitive _OutputCredited

class val _OutputPrepared
  let prior: _OutputReady
  let receipt: _LedgerReceipt

  new val create(prior': _OutputReady, receipt': _LedgerReceipt) =>
    prior = prior'
    receipt = receipt'

class val _OutputCommitted
  let ready: _OutputReady
  let receipt: _LedgerReceipt

  new val create(ready': _OutputReady, receipt': _LedgerReceipt) =>
    ready = ready'
    receipt = receipt'

primitive _OutputClose

type _OutputCause is (_LiveFailure | _ReceiverReject)

class val _OutputFailure
  let operation: String
  let cause: _OutputCause
  let checkpoint: (U64 | None)
  let frame: (U64 | None)
  let quota: (U64 | None)
  let _reason: String

  new val create(
    op: String,
    cause': _OutputCause,
    checkpoint': (U64 | None) = None,
    frame': (U64 | None) = None,
    quota': (U64 | None) = None,
    state: (_LedgerState | None) = None)
  =>
    operation = op
    cause = cause'
    checkpoint = checkpoint'
    frame = frame'
    quota = quota'
    _reason =
      match \exhaustive\ cause'
      | let reject: _ReceiverReject =>
        let detail =
          match \exhaustive\ reject.reason
          | _ReceiverStorageFailure => "storage failure"
          | _LedgerExhausted => "quota or counter exhausted"
          | let err: _LedgerError => _ReceiverProblem.description(err)
          end
        "receiver rejected / " + detail
      | _LedgerConflict if op == "data" =>
        "CREDIT checkpoint or sequence mismatch"
      | _LedgerConflict if op == "end" =>
        "END position or DRAINED head mismatch"
      | let err: _LiveFailure => _ReceiverProblem.description(err, state)
      end

  fun description(): String =>
    recover val
      let text = String
      text .> append("output / ") .> append(operation)
      match checkpoint
      | let n: U64 => text .> append(" / checkpoint ") .> append(n.string())
      end
      match frame
      | let n: U64 => text .> append(" / frame ") .> append(n.string())
      end
      match quota
      | let n: U64 => text .> append(" / quota ") .> append(n.string())
      end
      text.append(" / ")
      text.append(_reason)
      text
    end

type _OutputAction is
  ( _OutputOffer
  | _OutputReady
  | _OutputCredited
  | _OutputPrepared
  | _OutputCommitted
  | _OutputClose
  | _OutputFailure
  | _LedgerClosed
  | None )
