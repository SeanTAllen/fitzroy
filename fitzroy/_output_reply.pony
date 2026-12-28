primitive _OutputReply
  fun apply(
    wire: _ReceiverWire,
    live: _LiveWire,
    wait: _OutputWait,
    body: _Bytes)
    : (_OutputNext | _OutputFailure)
  =>
    let result =
      try
        match \exhaustive\ wait.request
        | let h: _OutputHello => _state(wire, h, wire.reply(body)?)
        | let r: _OutputResolve => _ready(wire, r, wire.reply(body)?)
        | let msg: _OutputLive => _check(live, msg, live.reply(body)?)?
        end
      else _LedgerInvalid
      end
    match \exhaustive\ result
    | let err: _OutputCause => wait.failure(err)
    | let step: (_OutputNext | _OutputFailure) => step
    end

  fun _state(w: _ReceiverWire, h: _OutputHello, reply: _ReceiverReply)
    : (_OutputResolve | _OutputCause | _OutputFailure)
  =>
    match \exhaustive\ reply
    | let err: _ReceiverReject => err
    | let _: _ReceiverReady => _LedgerInvalid
    | let m: _ReceiverState =>
      let receipt = h.decision.receipt
      let cp =
        match (h.decision.discard, m.state.next, receipt, m.state.head)
        | (let expected: _LedgerReceipt, _, _, _) =>
          if not _found(m.state.next, expected) then
            return _OutputFailure("hello", _LedgerDiverged, expected.cp_id)
          end
          expected.cp_id
        | (_, let a: _LedgerPrepared, _, _) => a.receipt.cp_id
        | (_, _, let r: _LedgerReceipt, _) => r.cp_id
        | (_, _, _, let prior: _LedgerReceipt) => prior.cp_id
        end
      match \exhaustive\ _LedgerRecovery(m.state, w.binding, w.session, receipt)
      | let err: _LedgerError => _OutputFailure("hello", err, cp)
      | let _: _LedgerAction =>
        // STATE omits the segment location. Send the original decision
        // and wait for READY even when recovery indicates an abort.
        _OutputResolve(h, m.quota, cp)
      end
    end

  fun _found(next: _LedgerNext, expected: _LedgerReceipt): Bool =>
    match \exhaustive\ next
    | let p: _LedgerPrepared => expected.matches(p.receipt)
    | let a: _LedgerAborted => expected.matches(a.receipt)
    | None => false
    end

  fun _ready(w: _ReceiverWire, r: _OutputResolve, reply: _ReceiverReply)
    : (_OutputReady | _OutputCause | _OutputFailure)
  =>
    match \exhaustive\ reply
    | let err: _ReceiverReject => err
    | let _: _ReceiverState => _LedgerInvalid
    | let m: _ReceiverReady =>
      let agreed = r.hello.decision.receipt
      if not _SameHead(m.head, agreed) then
        let cp = _OutputCheckpoint(m.head, r.checkpoint)
        return _OutputFailure("resolve", _LedgerDiverged, cp)
      end
      match \exhaustive\ _RestoreLedger(w.binding, w.session, agreed, None)
      | let s: _LedgerState => _OutputReady(s, r.quota, r.hello.decision)
      | let err: _LedgerError => err
      end
    end

  fun _check(
    live: _LiveWire,
    sent: _OutputLive,
    reply: _LiveReply)
    : (_OutputNext | _OutputCause | _OutputFailure) ?
  =>
    match (sent, reply)
    | (_, let err: _ReceiverReject) => err
    | (let d: _OutputData, let credit: _ReceiverCredit) =>
      let i = d.interval
      match credit.request.check(i.prior.state, i.key.cp_id)
      | let problem: _LedgerError => return problem
      end
      if credit.sequence == d.sequence then i else _LedgerConflict end
    | (let p: _OutputPrepared, let yes: _ReceiverYes) =>
      if p.receipt.matches(yes.receipt) then p else _LedgerConflict end
    | (let c: _OutputCommitted, let ack: _ReceiverCommitted) =>
      if c.receipt.matches(ack.receipt) then c else _LedgerConflict end
    | (let e: _OutputReady, let drain: _ReceiverDrained) =>
      let id = _OutputCheckpoint(e.state.head)
      if not _SameHead(e.state.head, drain.head) then
        let cp = _OutputCheckpoint(drain.head, id)
        return _OutputFailure("end", _LedgerConflict, cp)
      end
      _OutputConfirm(live.confirm(e.state)?, id)
    else _LedgerInvalid
    end
