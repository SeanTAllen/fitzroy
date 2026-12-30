class val _LedgerBinding
  let receiver: _Bytes
  let lineage: _Bytes
  let stream: String
  let schema: String

  new val create(
    receiver': _Bytes,
    lineage': _Bytes,
    stream': String,
    schema': String)
    ?
  =>
    if (not _ClusterIdBytes.valid(receiver')) or
      (not _ClusterIdBytes.valid(lineage')) or (stream'.size() == 0) or
      (stream'.size() > _Limits.bytes()) or (schema'.size() == 0) or
      (schema'.size() > _Limits.bytes())
    then
      error
    end
    receiver = receiver'
    lineage = lineage'
    stream = stream'
    schema = schema'

  fun matches(other: _LedgerBinding): Bool =>
    _DigestBytes.equal(receiver, other.receiver) and
      _DigestBytes.equal(lineage, other.lineage) and
      (stream == other.stream) and (schema == other.schema)

// The creation epoch stays fixed when a later session resolves the attempt.
// Keep only the predecessor's position and digest so a receipt cannot retain
// the entire history of the ledger.
class val _LedgerReceipt
  let binding: _LedgerBinding
  let epoch: U64
  let cp_id: U64
  let base: U64
  let previous: _Bytes
  let position: U64
  let count: U64
  let digest: _Bytes

  new val create(
    binding': _LedgerBinding,
    epoch': U64,
    cp_id': U64,
    base': U64,
    previous': _Bytes,
    position': U64,
    count': U64,
    digest': _Bytes)
  =>
    binding = binding'
    epoch = epoch'
    cp_id = cp_id'
    base = base'
    previous = previous'
    position = position'
    count = count'
    digest = digest'

  fun matches(other: _LedgerReceipt): Bool =>
    (epoch == other.epoch) and (cp_id == other.cp_id) and
      (base == other.base) and (position == other.position) and
      (count == other.count) and
      _DigestBytes.equal(previous, other.previous) and
      _DigestBytes.equal(digest, other.digest) and
      binding.matches(other.binding)

  // END follows the last DATA checkpoint without consuming an input frame.
  fun terminal(): Bool => position == base

  fun exhausted(): Bool =>
    terminal() or (cp_id == U64.max_value()) or (position == U64.max_value())

  fun valid(): Bool =>
    if (epoch == 0) or (cp_id == 0) or (position == 0) or
      (position < base) or (base == U64.max_value()) or
      (previous.size() != 32) or (digest.size() != 32) or
      (count > (U64.max_value() / _LedgerRecord.header_size()))
    then
      return false
    end
    if cp_id == 1 then
      (base == 0) and _DigestBytes.is_zero(previous)
    else
      base >= (cp_id - 1)
    end

  fun follows(head: (_LedgerReceipt | None)): Bool =>
    match \exhaustive\ head
    | None => cp_id == 1
    | let prior: _LedgerReceipt =>
      try
        (not prior.exhausted()) and (cp_id == (prior.cp_id +? 1)) and
          (epoch >= prior.epoch) and (base == prior.position) and
          _DigestBytes.equal(previous, prior.digest)
      else false
      end
    end

class val _LedgerPrepared
  let receipt: _LedgerReceipt

  new val create(receipt': _LedgerReceipt) => receipt = receipt'

class val _LedgerAborted
  let receipt: _LedgerReceipt

  new val create(receipt': _LedgerReceipt) => receipt = receipt'

type _LedgerNext is (_LedgerPrepared | _LedgerAborted | None)

primitive _LedgerInvalid
primitive _LedgerMismatch
primitive _LedgerStale
primitive _LedgerConflict
primitive _LedgerExhausted
primitive _LedgerDiverged

type _LedgerError is
  ( _LedgerInvalid
  | _LedgerMismatch
  | _LedgerStale
  | _LedgerConflict
  | _LedgerExhausted
  | _LedgerDiverged )

type _LedgerChange is (_LedgerState | _LedgerError)

primitive _RestoreLedger
  fun apply(
    binding: _LedgerBinding,
    fence: U64,
    head: (_LedgerReceipt | None),
    next: _LedgerNext)
    : _LedgerChange
  =>
    if fence == 0 then return _LedgerInvalid end
    match head
    | let h: _LedgerReceipt =>
      if not binding.matches(h.binding) then return _LedgerMismatch end
      if (not h.valid()) or (h.epoch > fence) then return _LedgerInvalid end
    end
    let r =
      match \exhaustive\ next
      | None => return _LedgerState._create(binding, fence, head, None)
      | let p: _LedgerPrepared => p.receipt
      | let a: _LedgerAborted =>
        if a.receipt.epoch == fence then return _LedgerInvalid end
        a.receipt
      end
    if not binding.matches(r.binding) then return _LedgerMismatch end
    if (not r.valid()) or (not r.follows(head)) or (r.epoch > fence) then
      return _LedgerInvalid
    end
    _LedgerState._create(binding, fence, head, next)
