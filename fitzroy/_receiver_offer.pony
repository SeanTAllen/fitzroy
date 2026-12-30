primitive _AwaitDecision
primitive _AwaitLive
primitive _AwaitCommit
primitive _AwaitConfirmation

type _ReceiverWait is
  (_AwaitDecision | _AwaitLive | _AwaitCommit | _AwaitConfirmation)

class val _ReceiverOffer
  let chunks: Array[ByteSeq] val
  let after: _ReceiverWait

  new val create(chunks': Array[ByteSeq] val, after': _ReceiverWait) =>
    chunks = chunks'
    after = after'

primitive _ReceiverConfirmed

type _ReceiverOutcome is
  (_ReceiverOffer | _ReceiverFailure | _ReceiverConfirmed | _LedgerClosed)

class val _ReceiverFailure
  let reason: _ReceiverReason
  let detail: String
  let rejection: (Array[ByteSeq] val | None)

  new val create(
    reason': _ReceiverReason,
    detail': String,
    wire: (_ReceiverWire | _LiveWire | None))
  =>
    reason = reason'
    detail = detail'
    rejection =
      match wire
      | let w: (_ReceiverWire | _LiveWire) => w.reject(reason)
      end

primitive _ReceiverProblem
  fun reason(err: _LiveFailure): _ReceiverReason =>
    match \exhaustive\ err
    | let e: _LedgerError => e
    | _LedgerOrder | let _: _MeasureError => _LedgerInvalid
    | _LedgerQuota => _LedgerExhausted
    | _SegmentVersion | _SegmentDigestError | _SegmentIOError
    | _LedgerClosed | let _: String => _ReceiverStorageFailure
    end

  fun description(err: _LiveFailure, state: (_LedgerState | None) = None)
    : String
  =>
    match \exhaustive\ err
    | let s: String => s
    | _LedgerClosed => "ledger handle closed"
    | _LedgerConflict => "conflicting receipt or checkpoint"
    | _LedgerDiverged => "worker and receiver histories diverged"
    | _LedgerExhausted =>
      match state
      | let s: _LedgerState =>
        let max = U64.max_value()
        if s.fence == max then return "session exhausted" end
        match s.head
        | let r: _LedgerReceipt =>
          if r.terminal() then return "ledger finalized" end
          if r.cp_id == max then return "checkpoint exhausted" end
          if r.position == max then return "input position exhausted" end
        end
      end
      "counter exhausted"
    | let e: _SegmentError => _SegmentReason(e)
    end
