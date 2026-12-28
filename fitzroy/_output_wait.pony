class val _OutputHello
  let decision: _WorkerDecision
  let resolve: Array[ByteSeq] val

  new val create(decision': _WorkerDecision, resolve': Array[ByteSeq] val) =>
    decision = decision'
    resolve = resolve'

class val _OutputResolve
  let hello: _OutputHello
  let quota: U64
  let checkpoint: (U64 | None)

  new val create(hello': _OutputHello, quota': U64, cp: (U64 | None)) =>
    hello = hello'
    quota = quota'
    checkpoint = cp

class _OutputInterval
  let prior: _OutputReady
  let key: _LedgerRequest
  let seal: _SegmentSealer

  new create(
    prior': _OutputReady,
    key': _LedgerRequest,
    seal': _SegmentSealer)
  =>
    prior = prior'
    key = key'
    seal = seal'

class _OutputData
  let interval: _OutputInterval
  let sequence: U64
  let frame: U64

  new create(interval': _OutputInterval, sequence': U64, frame': U64) =>
    interval = interval'
    sequence = sequence'
    frame = frame'

class val _OutputConfirm
  let chunks: Array[ByteSeq] val
  let checkpoint: (U64 | None)

  new val create(chunks': Array[ByteSeq] val, cp: (U64 | None)) =>
    chunks = chunks'
    checkpoint = cp

primitive _OutputNew

type _OutputLive is
  (_OutputData | _OutputPrepared | _OutputCommitted | _OutputReady)

type _OutputRequest is (_OutputHello | _OutputResolve | _OutputLive)

type _OutputNext is
  ( _OutputResolve | _OutputReady | _OutputInterval
  | _OutputPrepared | _OutputCommitted | _OutputConfirm )

type _OutputPhase is
  ( _OutputNew | _OutputWait | _OutputReady | _OutputInterval
  | _OutputPrepared | _OutputConfirm | _LedgerClosed )

// If a valid reply arrives first, withhold the next action until the
// matching write completes. Report failures immediately.
class _OutputWait
  let request: _OutputRequest
  embed exchange: _Exchange = _Exchange
  var next: (_OutputNext | None) = None

  new create(request': _OutputRequest) => request = request'

  fun failure(cause: _OutputCause): _OutputFailure =>
    let op =
      match \exhaustive\ request
      | let _: _OutputHello => "hello"
      | let _: _OutputResolve => "resolve"
      | let d: _OutputData box =>
        return _OutputFailure(
          "data", cause, d.interval.key.cp_id, d.frame, d.interval.prior.quota)
      | let _: _OutputPrepared => "prepare"
      | let _: _OutputCommitted => "commit"
      | let _: _OutputReady => "end"
      end
    _OutputFailure(op, cause, checkpoint())

  fun checkpoint(): (U64 | None) =>
    match \exhaustive\ request
    | let h: _OutputHello =>
      match next
      | let pending: _OutputResolve => pending.checkpoint
      else _OutputCheckpoint.startup(h.decision)
      end
    | let r: _OutputResolve => r.checkpoint
    | let d: _OutputData box => d.interval.key.cp_id
    | let p: _OutputPrepared => p.receipt.cp_id
    | let c: _OutputCommitted => c.receipt.cp_id
    | let e: _OutputReady => _OutputCheckpoint(e.state.head)
    end

primitive _OutputCheckpoint
  fun startup(d: _WorkerDecision): (U64 | None) =>
    apply(d.receipt, apply(d.discard))

  fun apply(value: (_LedgerReceipt | None), preferred: (U64 | None) = None)
    : (U64 | None)
  =>
    match (preferred, value)
    | (let n: U64, _) => n
    | (_, let r: _LedgerReceipt) => r.cp_id
    end
