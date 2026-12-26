use buffered = "buffered"
use m = "msgpack"

class val _ReceiverState
  let state: _LedgerState
  let quota: U64

  new val create(state': _LedgerState, quota': U64) =>
    state = state'
    quota = quota'

class val _ReceiverReady
  let head: (_LedgerReceipt | None)

  new val create(head': (_LedgerReceipt | None)) => head = head'

primitive _ReceiverStorageFailure

type _ReceiverReason is (_LedgerError | _ReceiverStorageFailure)

class val _ReceiverReject
  let reason: _ReceiverReason

  new val create(reason': _ReceiverReason) => reason = reason'

type _ReceiverReply is (_ReceiverState | _ReceiverReady | _ReceiverReject)

primitive _ReceiverProtocol
  fun version(): U64 => 1

  // Include the widest array, integer and binary headers, even for tags.
  fun hello(): USize => (2 * _Limits.bytes()) + 5 + (3 * 9) + (4 * 5) + 32
  fun decision(): USize => 5 + (3 * 9) + _receipt()
  fun reply(): USize => 5 + (5 * 9) + (2 * _receipt())
  fun request_live(): USize => _Limits.bytes() + 5 + (7 * 9) + 5
  fun reply_live(): USize => 5 + (4 * 9) + _receipt()
  fun _receipt(): USize => 5 + (5 * 9) + (2 * (5 + 32))

// HELLO binds one connection. Later messages omit the names and IDs, so
// check the original owner before encoding and use this wire only for that
// connection.
class val _ReceiverWire
  let binding: _LedgerBinding
  let session: U64

  new val create(binding': _LedgerBinding, session': U64) ? =>
    if session' == 0 then error end
    binding = binding'
    session = session'

  new val open(body: _Bytes) ? =>
    let input = _ReceiverInput(body, _ReceiverProtocol.hello())?
    if (input.kind != 32) or (input.arity != 7) then error end
    session = input.session
    let id = input.fixed(16)?
    let lineage = input.fixed(16)?
    let stream = input.name()?
    let schema = input.name()?
    input.finish()?
    binding = _LedgerBinding(id, lineage, stream, schema)?

  fun hello(): Array[ByteSeq] val ? =>
    let out = _start(7, 32)
    m.MessagePackEncoder.bin(out, binding.receiver)?
    m.MessagePackEncoder.bin(out, binding.lineage)?
    m.MessagePackEncoder.bin(out, binding.stream)?
    m.MessagePackEncoder.bin(out, binding.schema)?
    _frame(out)

  fun resolve(worker: _WorkerDecision): Array[ByteSeq] val ? =>
    _owner(worker.binding, worker.session)?
    match \exhaustive\ worker.receipt
    | None => _frame(_start(3, 34))
    | let r: _LedgerReceipt =>
      if (not binding.matches(r.binding)) or (not r.valid()) or
        (r.epoch >= session)
      then
        error
      end
      let out = _start(4, 35)
      _receipt(out, r)?
      _frame(out)
    end

  fun decision(body: _Bytes): _WorkerDecision ? =>
    let input = _ReceiverInput(body, _ReceiverProtocol.decision())?
    if input.session != session then error end
    let result =
      match (input.kind, input.arity)
      | (34, 3) => _WorkerDecision.genesis(binding, session)
      | (35, 4) =>
        _WorkerDecision.checkpoint(binding, session, input.receipt(binding)?)
      else error
      end
    input.finish()?
    result

  fun state(saved: _LedgerState, quota: U64): Array[ByteSeq] val ? =>
    _owner(saved.binding, saved.fence)?
    _history(saved.head, saved.next)?
    let out = _start(7, 33)
    m.MessagePackEncoder.uint(out, quota)
    _optional(out, saved.head)?
    match \exhaustive\ saved.next
    | None =>
      m.MessagePackEncoder.uint(out, 0)
      m.MessagePackEncoder.nil(out)
    | let p: _LedgerPrepared =>
      m.MessagePackEncoder.uint(out, 1)
      _receipt(out, p.receipt)?
    | let a: _LedgerAborted =>
      m.MessagePackEncoder.uint(out, 2)
      _receipt(out, a.receipt)?
    end
    _frame(out)

  fun ready(saved: _LedgerState): Array[ByteSeq] val ? =>
    _owner(saved.binding, saved.fence)?
    // Aborting leaves the head unchanged. A matching head alone cannot
    // show that the receiver finished resolving the preparation.
    match saved.next
    | let _: _LedgerPrepared => error
    end
    _history(saved.head, saved.next)?
    let out = _start(4, 36)
    _optional(out, saved.head)?
    _frame(out)

  fun reject(reason: _ReceiverReason): Array[ByteSeq] val =>
    let code: U64 =
      match \exhaustive\ reason
      | _LedgerMismatch => 1
      | _LedgerStale => 2
      | _LedgerConflict => 3
      | _ReceiverStorageFailure => 4
      | _LedgerExhausted => 5
      | _LedgerInvalid => 6
      | _LedgerDiverged => 7
      end
    let out = _start(4, 37)
    m.MessagePackEncoder.uint(out, code)
    _frame(out)

  fun reply(body: _Bytes): _ReceiverReply ? =>
    let input = _ReceiverInput(body, _ReceiverProtocol.reply())?
    if input.session != session then error end
    let result =
      match (input.kind, input.arity)
      | (33, 7) =>
        let quota = input.uint()?
        let head = input.optional(binding)?
        let next = input.successor(binding)?
        _ReceiverState(_history(head, next)?, quota)
      | (36, 4) => _ReceiverReady(input.optional(binding)?)
      | (37, 4) => _ReceiverReject(input.reason()?)
      else error
      end
    input.finish()?
    result

  fun _owner(b: _LedgerBinding, epoch: U64) ? =>
    if epoch != session then error end
    if (binding isnt b) and (not binding.matches(b)) then error end

  fun _history(head: (_LedgerReceipt | None), next: _LedgerNext)
    : _LedgerState ?
  =>
    // The fence for recovery must be newer than all reported attempts.
    match head
    | let r: _LedgerReceipt if r.epoch >= session => error
    end
    match next
    | let p: _LedgerPrepared if p.receipt.epoch >= session => error
    end
    _RestoreLedger(binding, session, head, next) as _LedgerState

  fun _start(arity: U32, kind: U64): buffered.Writer =>
    let out: buffered.Writer = buffered.Writer
    m.MessagePackEncoder.array(out, arity)
    m.MessagePackEncoder.uint(out, _ReceiverProtocol.version())
    m.MessagePackEncoder.uint(out, kind)
    m.MessagePackEncoder.uint(out, session)
    out

  fun _optional(out: buffered.Writer, head: (_LedgerReceipt | None)) ? =>
    match \exhaustive\ head
    | None => m.MessagePackEncoder.nil(out)
    | let r: _LedgerReceipt => _receipt(out, r)?
    end

  fun _receipt(out: buffered.Writer, r: _LedgerReceipt) ? =>
    m.MessagePackEncoder.array(out, 7)
    m.MessagePackEncoder.uint(out, r.epoch)
    m.MessagePackEncoder.uint(out, r.cp_id)
    m.MessagePackEncoder.uint(out, r.base)
    m.MessagePackEncoder.bin(out, r.previous)?
    m.MessagePackEncoder.uint(out, r.position)
    m.MessagePackEncoder.uint(out, r.count)
    m.MessagePackEncoder.bin(out, r.digest)?

  fun _frame(out: buffered.Writer): Array[ByteSeq] val =>
    let header = buffered.Writer
    header.u32_be(out.size().u32())
    let chunks = header.done()
    chunks.append(out.done())
    consume chunks
