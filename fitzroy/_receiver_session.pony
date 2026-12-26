class _ConfirmingLedger
  let ready: _ReadyLedger

  new create(ready': _ReadyLedger) => ready = ready'

type _LivePhase is
  (_ReadyLedger | _WritingLedger | _PreparedLedger | _ConfirmingLedger)

type _ReceiverPhase is
  ( _VerifiedLedger
  | (_ReceiverWire, _FencedLedger)
  | (_LiveWire, _LivePhase)
  | _LedgerClosed )

// The caller passes one complete body after the previous write completes.
// On disconnect, release the current owner without deciding a preparation.
class _ReceiverSession
  var _phase: _ReceiverPhase
  let _quota: U64

  new create(verified: _VerifiedLedger, quota: U64) =>
    _phase = verified
    _quota = quota

  fun ref dispose() =>
    match \exhaustive\ _phase = _LedgerClosed
    | let v: _VerifiedLedger => v.dispose()
    | (_, let f: _FencedLedger) => f.dispose()
    | (_, let c: _ConfirmingLedger) => c.ready.dispose()
    | (_, let l: (_ReadyLedger | _WritingLedger | _PreparedLedger)) =>
      l.dispose()
    | _LedgerClosed => None
    end

  fun ref request(body: _Bytes): _ReceiverOutcome =>
    match \exhaustive\ _phase
    | let v: _VerifiedLedger => _hello(v, body)
    | (let w: _ReceiverWire, let f: _FencedLedger) => _decide(w, f, body)
    | (let w: _LiveWire, let l: _LivePhase) =>
      let msg =
        try w.request(body)?
        else return _fail(w, "live message", _LedgerInvalid)
        end
      _live(w, l, msg)
    | _LedgerClosed => _LedgerClosed
    end

  fun ref _hello(v: _VerifiedLedger, body: _Bytes): _ReceiverOutcome =>
    let w =
      try _ReceiverWire.open(body)?
      else return _fail(None, "hello", _LedgerInvalid)
      end
    match \exhaustive\ v.fence(w.binding, w.session)
    | let err: _LedgerFailure => _fail(w, "fence", err)
    | let f: _FencedLedger =>
      // When the lock changes hands, save its new owner before encoding
      // so _fail can release it.
      _phase = (w, f)
      try _ReceiverOffer(w.state(f.state, _quota)?, _AwaitDecision)
      else _fail(w, "state", "cannot encode reply")
      end
    end

  fun ref _decide(w: _ReceiverWire, f: _FencedLedger, body: _Bytes)
    : _ReceiverOutcome
  =>
    let decision =
      try w.decision(body)?
      else return _fail(w, "decision", _LedgerInvalid)
      end
    let cp =
      match f.state.next
      | let p: _LedgerPrepared => p.receipt.cp_id
      else _checkpoint(decision.receipt, f.state.head)
      end
    match \exhaustive\ f.reconcile(decision)
    | let err: _LedgerFailure => _fail(w, "reconcile", err, cp)
    | let ready: _ReadyLedger =>
      _phase = (_LiveWire(w), ready)
      try _ReceiverOffer(w.ready(ready.state)?, _AwaitLive)
      else _fail(w, "ready", "cannot encode reply", cp)
      end
    end

  fun ref _live(w: _LiveWire, phase: _LivePhase, msg: _LiveRequest)
    : _ReceiverOutcome
  =>
    match \exhaustive\ phase
    | let ready: _ReadyLedger =>
      match \exhaustive\ msg
      | let first: (_ReceiverData | _ReceiverPrepare) =>
        let key =
          match \exhaustive\ first
          | let d: _ReceiverData => d.request
          | let m: _ReceiverPrepare => m.request
          end
        match \exhaustive\ ready.begin(key, _quota)
        | let detail: String =>
          // The attempt already reports the operation and checkpoint.
          dispose()
          _ReceiverFailure(_ReceiverStorageFailure, detail, w)
        | let err: _LiveFailure =>
          _fail(w, "begin", err, key.cp_id where state = ready.state)
        | let writer: _WritingLedger =>
          _phase = (w, writer)
          _write(w, writer, first)
        end
      | let c: _LiveCommit =>
        let key = c.request
        match \exhaustive\ ready.repeat_commit(c)
        | let err: _LedgerFailure => _fail(w, "commit", err, key.cp_id)
        | let saved: _LedgerReceipt => _committed(w, key, saved)
        end
      | let e: _ReceiverEnd =>
        if not _SameHead(ready.state.head, e.head) then
          let op = _conflict("end", ready.state.head, e.head)
          return _fail(w, op, _LedgerConflict)
        end
        _phase = (w, _ConfirmingLedger(ready))
        try _ReceiverOffer(w.drained(ready.state)?, _AwaitConfirmation)
        else
          _fail(w, "drained", "cannot encode reply", _checkpoint(e.head))
        end
      | let m: _ReceiverConfirm =>
        _unexpected(w, m, ready.state.head)
      end
    | let writer: _WritingLedger =>
      match msg
      | let m: (_ReceiverData | _ReceiverPrepare) => _write(w, writer, m)
      else _unexpected(w, msg)
      end
    | let p: _PreparedLedger => _prepared(w, p, msg)
    | let c: _ConfirmingLedger =>
      match msg
      | let m: _ReceiverConfirm =>
        if not _SameHead(c.ready.state.head, m.head) then
          let op = _conflict("confirm", c.ready.state.head, m.head)
          return _fail(w, op, _LedgerConflict)
        end
        dispose()
        _ReceiverConfirmed
      else _unexpected(w, msg, c.ready.state.head)
      end
    end

  fun ref _write(
    w: _LiveWire,
    writer: _WritingLedger,
    msg: (_ReceiverData | _ReceiverPrepare))
    : _ReceiverOutcome
  =>
    match \exhaustive\ msg
    | let d: _ReceiverData =>
      let k = d.request
      match writer.add(k, d.sequence, d.frame, d.ordinal, [d.body])
      | let err: _LiveFailure =>
        return _fail(w, "data", err, k.cp_id, d.frame)
      end
      try _ReceiverOffer(w.credit(k, d.sequence)?, _AwaitLive)
      else _fail(w, "credit", "cannot encode reply", k.cp_id, d.frame)
      end
    | let m: _ReceiverPrepare =>
      let k = m.request
      match \exhaustive\ writer.prepare(k, m.receipt)
      | let err: _LiveFailure => _fail(w, "prepare", err, k.cp_id)
      | let p: _PreparedLedger =>
        _phase = (w, p)
        _yes(w, k, p.receipt)
      end
    end

  fun ref _prepared(w: _LiveWire, p: _PreparedLedger, msg: _LiveRequest)
    : _ReceiverOutcome
  =>
    match msg
    | let m: _ReceiverPrepare =>
      let k = m.request
      match \exhaustive\ p.repeat_prepare(k, m.receipt)
      | let err: _LedgerFailure => _fail(w, "prepare", err, k.cp_id)
      | let saved: _LedgerReceipt => _yes(w, k, saved)
      end
    | let decision: _LiveCommit =>
      let k = decision.request
      match \exhaustive\ p.commit(decision)
      | let err: _LedgerFailure => _fail(w, "commit", err, k.cp_id)
      | let ready: _ReadyLedger =>
        _phase = (w, ready)
        match \exhaustive\ ready.state.head
        | let r: _LedgerReceipt => _committed(w, k, r)
        | None => _fail(w, "commit", "missing head", k.cp_id)
        end
      end
    else _unexpected(w, msg, p.receipt)
    end

  fun ref _yes(w: _LiveWire, k: _LedgerRequest, r: _LedgerReceipt)
    : _ReceiverOutcome
  =>
    try _ReceiverOffer(w.yes(k, r)?, _AwaitCommit)
    else _fail(w, "yes", "cannot encode reply", k.cp_id)
    end

  fun ref _committed(w: _LiveWire, k: _LedgerRequest, r: _LedgerReceipt)
    : _ReceiverOutcome
  =>
    try _ReceiverOffer(w.committed(k, r)?, _AwaitLive)
    else _fail(w, "committed", "cannot encode reply", k.cp_id)
    end

  fun _conflict(
    op: String,
    saved: (_LedgerReceipt | None),
    supplied: (_LedgerReceipt | None))
    : String
  =>
    op + " / receiver " + _head(saved) + " / worker " + _head(supplied)

  fun _head(head: (_LedgerReceipt | None)): String =>
    match head
    | let r: _LedgerReceipt => "checkpoint " + r.cp_id.string()
    else "genesis"
    end

  fun _checkpoint(
    supplied: (_LedgerReceipt | None),
    saved: (_LedgerReceipt | None) = None)
    : (U64 | None)
  =>
    match (supplied, saved)
    | (let r: _LedgerReceipt, _) => r.cp_id
    | (_, let r: _LedgerReceipt) => r.cp_id
    end

  fun ref _unexpected(
    w: _LiveWire,
    msg: _LiveRequest,
    saved: (_LedgerReceipt | None) = None)
    : _ReceiverFailure
  =>
    let err = _LedgerInvalid
    match \exhaustive\ msg
    | let m: _ReceiverData =>
      _fail(w, "unexpected data", err, m.request.cp_id, m.frame)
    | let m: _ReceiverPrepare =>
      _fail(w, "unexpected prepare", err, m.request.cp_id)
    | let m: _LiveCommit =>
      _fail(w, "unexpected commit", err, m.request.cp_id)
    | let m: _ReceiverEnd =>
      _fail(w, "unexpected end", err, _checkpoint(m.head, saved))
    | let m: _ReceiverConfirm =>
      _fail(w, "unexpected confirm", err, _checkpoint(m.head, saved))
    end

  fun ref _fail(
    wire: (_ReceiverWire | _LiveWire | None),
    op: String,
    err: _LiveFailure,
    cp: (U64 | None) = None,
    frame: (U64 | None) = None,
    state: (_LedgerState | None) = None)
    : _ReceiverFailure
  =>
    dispose()
    let quota = _quota
    let detail: String =
      recover val
        let text = String .> append("receiver / ") .> append(op)
        match cp
        | let n: U64 => text .> append(" / checkpoint ") .> append(n.string())
        end
        match frame
        | let n: U64 => text .> append(" / frame ") .> append(n.string())
        end
        if err is _LedgerQuota then
          text .> append(" / quota ") .> append(quota.string())
        end
        text.append(" / ")
        text.append(_ReceiverProblem.description(err, state))
        text
      end
    _ReceiverFailure(_ReceiverProblem.reason(err), detail, wire)
