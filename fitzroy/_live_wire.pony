use buffered = "buffered"
use m = "msgpack"

class val _LiveWire
  let _wire: _ReceiverWire

  new val create(wire: _ReceiverWire) => _wire = wire

  fun data(
    key: _LedgerRequest,
    sequence: U64,
    frame: U64,
    ordinal: U64,
    chunks: Array[ByteSeq] val)
    : Array[ByteSeq] val ?
  =>
    if (sequence == 0) or (ordinal == 0) or
      ((frame == 0) and (key.cp_id == 1))
    then
      error
    end
    (let size, let empty, let failure) = _Measure.check(chunks)
    if failure isnt None then error end
    let out = _start(8, 38, key)?
    m.MessagePackEncoder.uint(out, sequence)
    m.MessagePackEncoder.uint(out, frame)
    m.MessagePackEncoder.uint(out, ordinal)
    _ScatterBin(out, size, empty, chunks)

  fun credit(key: _LedgerRequest, sequence: U64): Array[ByteSeq] val ? =>
    if sequence == 0 then error end
    let out = _start(5, 39, key)?
    m.MessagePackEncoder.uint(out, sequence)
    _wire._frame(out)

  fun prepare(key: _LedgerRequest, r: _LedgerReceipt): Array[ByteSeq] val ? =>
    _proof(40, key, r)?

  fun yes(key: _LedgerRequest, r: _LedgerReceipt): Array[ByteSeq] val ? =>
    _proof(41, key, r)?

  fun commit(decision: _LiveCommit): Array[ByteSeq] val ? =>
    _proof(42, decision.request, decision.receipt)?

  fun committed(key: _LedgerRequest, r: _LedgerReceipt): Array[ByteSeq] val ? =>
    _proof(43, key, r)?

  fun finish(state: _LedgerState): Array[ByteSeq] val ? => _drain(44, state)?

  fun drained(state: _LedgerState): Array[ByteSeq] val ? => _drain(45, state)?

  fun confirm(state: _LedgerState): Array[ByteSeq] val ? => _drain(46, state)?

  fun reject(reason: _ReceiverReason): Array[ByteSeq] val =>
    _wire.reject(reason)

  fun request(body: _Bytes): _LiveRequest ? =>
    let input = _input(body, _ReceiverProtocol.request_live())?
    let b = _wire.binding
    let result =
      match (input.kind, input.arity)
      | (38, 8) =>
        let k = _key(input)?
        let sequence = input.positive()?
        let frame = input.uint()?
        if (frame == 0) and (k.cp_id == 1) then error end
        let ordinal = input.positive()?
        _ReceiverData(k, sequence, frame, ordinal, input.payload()?)
      | (40, 5) =>
        let k = _key(input)?
        _ReceiverPrepare(k, input.current(b, k.cp_id)?)
      | (42, 5) =>
        let k = _key(input)?
        _LiveCommit(k, input.current(b, k.cp_id)?)
      | (44, 4) => _ReceiverEnd(input.terminal(b)?)
      | (46, 4) => _ReceiverConfirm(input.terminal(b)?)
      else error
      end
    input.finish()?
    result

  fun reply(body: _Bytes): _LiveReply ? =>
    let input = _input(body, _ReceiverProtocol.reply_live())?
    let b = _wire.binding
    let result =
      match (input.kind, input.arity)
      | (37, 4) => _ReceiverReject(input.reason()?)
      | (39, 5) =>
        let k = _key(input)?
        _ReceiverCredit(k, input.positive()?)
      | (41, 5) =>
        let k = _key(input)?
        _ReceiverYes(k, input.current(b, k.cp_id)?)
      | (43, 5) =>
        let k = _key(input)?
        _ReceiverCommitted(k, input.current(b, k.cp_id)?)
      | (45, 4) => _ReceiverDrained(input.terminal(b)?)
      else error
      end
    input.finish()?
    result

  fun _input(body: _Bytes, limit: USize): _ReceiverInput ? =>
    let input = _ReceiverInput(body, limit)?
    if input.session != _wire.session then error end
    input

  fun _key(input: _ReceiverInput): _LedgerRequest ? =>
    _LedgerRequest(_wire.binding, input.session, input.positive()?)

  fun _start(arity: U32, kind: U64, key: _LedgerRequest): buffered.Writer ? =>
    _wire._owner(key.binding, key.session)?
    if key.cp_id == 0 then error end
    let out = _wire._start(arity, kind)
    m.MessagePackEncoder.uint(out, key.cp_id)
    out

  fun _proof(kind: U64, key: _LedgerRequest, r: _LedgerReceipt)
    : Array[ByteSeq] val ?
  =>
    let out = _start(5, kind, key)?
    _wire._owner(r.binding, r.epoch)?
    if (r.cp_id != key.cp_id) or (not r.valid()) then error end
    _wire._receipt(out, r)?
    _wire._frame(out)

  fun _drain(kind: U64, state: _LedgerState): Array[ByteSeq] val ? =>
    _wire._owner(state.binding, state.fence)?
    match state.next
    | let _: _LedgerPrepared => error
    end
    // An abort can leave an older head, even at the end of a live session.
    _RestoreLedger(state.binding, state.fence, state.head, state.next)
      as _LedgerState
    let out = _wire._start(4, kind)
    _wire._optional(out, state.head)?
    _wire._frame(out)
