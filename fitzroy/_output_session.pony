// Dispatch each offer once. Pass only the matching write completion.
// Except for CONFIRM, pass one complete reply body. Either callback
// can arrive first.
class _OutputSession
  let _wire: _ReceiverWire
  embed _live: _LiveWire
  var _phase: _OutputPhase = _OutputNew

  new create(wire: _ReceiverWire) =>
    _wire = wire
    _live = _LiveWire(wire)

  fun ref dispose() => _phase = _LedgerClosed

  fun readable(): Bool =>
    match _phase
    | let w: _OutputWait box => not w.exchange.answered()
    else false
    end

  fun ref start(decision: _WorkerDecision): _OutputAction =>
    if _phase isnt _OutputNew then return _unexpected("start") end
    try
      // Validate the saved decision before HELLO can advance the fence.
      match decision.discard
      | let r: _LedgerReceipt =>
        if (not r.valid()) or r.terminal() or
          (not r.binding.matches(decision.binding)) or
          (r.epoch >= decision.session) or (not r.follows(decision.receipt))
        then
          error
        end
      end
      let request = _OutputHello(decision, _wire.resolve(decision)?)
      _send(request, _wire.hello()?)
    else
      let cp = _OutputCheckpoint.startup(decision)
      _stop(_OutputFailure("start", _LedgerInvalid, cp))
    end

  fun ref _send(request: _OutputRequest, chunks: Array[ByteSeq] val)
    : _OutputOffer
  =>
    _phase = _OutputWait(request)
    _OutputOffer(chunks)

  fun ref sent(): _OutputAction =>
    match _phase
    | let w: _OutputWait =>
      if not w.exchange.sent() then return None end
      match \exhaustive\ w.next
      | let step: _OutputNext => _advance(step)
      | None =>
        _Unreachable()
        _stop(w.failure(_LedgerInvalid))
      end
    | let _: _OutputConfirm =>
      dispose()
      _OutputClose
    else _unexpected("sent")
    end

  fun ref reply(body: _Bytes): _OutputAction =>
    match _phase
    | let w: _OutputWait =>
      if w.exchange.answered() then return _stop(w.failure(_LedgerInvalid)) end
      match \exhaustive\ _OutputReply(_wire, _live, w, body)
      | let err: _OutputFailure => _stop(err)
      | let step: _OutputNext =>
        try
          if w.exchange.answer()? then return _advance(step) end
          w.next = step
          None
        else
          _Unreachable()
          _stop(w.failure(_LedgerInvalid))
        end
      end
    else _unexpected("reply")
    end

  fun ref _advance(step: _OutputNext): _OutputAction =>
    match \exhaustive\ step
    | let r: _OutputResolve => _send(r, r.hello.resolve)
    | let ready: _OutputReady =>
      _phase = ready
      ready
    | let interval: _OutputInterval =>
      _phase = interval
      _OutputCredited
    | let vote: _OutputPrepared =>
      _phase = vote
      vote
    | let published: _OutputCommitted =>
      _phase = published.ready
      published
    | let final: _OutputConfirm =>
      _phase = final
      _OutputOffer(final.chunks)
    end

  fun ref record(frame: U64, chunks: Array[ByteSeq] val): _OutputAction =>
    if _phase is _LedgerClosed then return _LedgerClosed end
    match \exhaustive\ _interval("data", None, frame)
    | let err: _OutputFailure => _stop(err)
    | let i: _OutputInterval =>
      let cp = i.key.cp_id
      (let seq, let ord, let problem) = i.seal.record(frame, chunks)
      match \exhaustive\ problem
      | let failure: _SegmentError =>
        _stop(_OutputFailure("data", failure, cp, frame, i.prior.quota))
      | None =>
        try
          let parts = _live.data(i.key, seq, frame, ord, chunks)?
          _send(_OutputData(i, seq, frame), parts)
        else _stop(_OutputFailure("data", _LedgerInvalid, cp, frame))
        end
      end
    end

  fun ref prepare(cp: U64, position: U64): _OutputAction =>
    if _phase is _LedgerClosed then return _LedgerClosed end
    match \exhaustive\ _interval("prepare", cp, None)
    | let err: _OutputFailure => _stop(err)
    | let i: _OutputInterval =>
      match \exhaustive\ i.seal.finish(position)
      | let failure: _SegmentError =>
        _stop(_OutputFailure("prepare", failure, cp))
      | let receipt: _LedgerReceipt =>
        try
          let chunks = _live.prepare(i.key, receipt)?
          _send(_OutputPrepared(i.prior, receipt), chunks)
        else _stop(_OutputFailure("prepare", _LedgerInvalid, cp))
        end
      end
    end

  fun ref _interval(op: String, cp: (U64 | None), frame: (U64 | None))
    : (_OutputInterval | _OutputFailure)
  =>
    match _phase
    | let i: _OutputInterval =>
      if (cp isnt None) and (cp isnt i.key.cp_id) then
        return _OutputFailure(op, _LedgerConflict, cp, frame)
      end
      i
    | let ready: _OutputReady =>
      let state = ready.state
      let id = _LedgerSuccessor(state.head)
      if not ready.can_advance() then
        let known = _OutputCheckpoint(state.head, id)
        return _OutputFailure(op, _LedgerExhausted, known, frame, None, state)
      end
      match \exhaustive\ id
      | None =>
        _Unreachable()
        _OutputFailure(op, _LedgerExhausted, cp, frame)
      | let n: U64 =>
        if (cp isnt None) and (cp isnt n) then
          return _OutputFailure(op, _LedgerConflict, cp, frame)
        end
        let b = state.binding
        let epoch = state.fence
        match \exhaustive\ _Segment.sealer(b, epoch, state.head, ready.quota)
        | let s: _SegmentSealer =>
          _OutputInterval(ready, _LedgerRequest(b, epoch, n), s)
        | let err: _SegmentError => _OutputFailure(op, err, n, frame)
        end
      end
    else
      let id = if cp is None then _checkpoint() else cp end
      _OutputFailure(op, _LedgerInvalid, id, frame)
    end

  // The worker must persist this decision before calling commit. A vote
  // alone permits neither publication nor acknowledgment of the checkpoint.
  fun ref commit(decision: _LiveCommit): _OutputAction =>
    match _phase
    | let p: _OutputPrepared =>
      let cp = p.receipt.cp_id
      let prior = p.prior.state
      match decision.check(prior, p.receipt)
      | let err: _LedgerError => return _stop(_OutputFailure("commit", err, cp))
      end
      let state = _RestoreLedger(prior.binding, prior.fence, p.receipt, None)
      match \exhaustive\ state
      | let failure: _LedgerError =>
        _stop(_OutputFailure("commit", failure, cp))
      | let s: _LedgerState =>
        let next = _OutputReady(s, p.prior.quota)
        try _send(_OutputCommitted(next, p.receipt), _live.commit(decision)?)
        else _stop(_OutputFailure("commit", _LedgerInvalid, cp))
        end
      end
    else _unexpected("commit")
    end

  fun ref finish(position: U64): _OutputAction =>
    match _phase
    | let ready: _OutputReady =>
      let cp = _OutputCheckpoint(ready.state.head)
      if position != ready.position() then
        return _stop(_OutputFailure("end", _LedgerConflict, cp))
      end
      try _send(ready, _live.finish(ready.state)?)
      else _stop(_OutputFailure("end", _LedgerInvalid, cp))
      end
    else _unexpected("end")
    end

  fun ref _unexpected(op: String): (_LedgerClosed | _OutputFailure) =>
    if _phase is _LedgerClosed then return _LedgerClosed end
    _stop(_OutputFailure(op, _LedgerInvalid, _checkpoint()))

  fun _checkpoint(): (U64 | None) =>
    match \exhaustive\ _phase
    | let w: _OutputWait box => w.checkpoint()
    | let e: _OutputReady => _OutputCheckpoint(e.state.head)
    | let i: _OutputInterval box => i.key.cp_id
    | let p: _OutputPrepared => p.receipt.cp_id
    | let c: _OutputConfirm => c.checkpoint
    | _OutputNew | _LedgerClosed => None
    end

  fun ref _stop(err: _OutputFailure): _OutputFailure =>
    dispose()
    err
