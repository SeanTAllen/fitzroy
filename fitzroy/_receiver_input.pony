use m = "msgpack"

class _ReceiverInput
  embed _reader: m.ZeroCopyReader = m.ZeroCopyReader
  let arity: U32
  let kind: U64
  let session: U64

  new create(body: _Bytes, limit: USize) ? =>
    if (body.size() == 0) or (body.size() > limit) then error end
    _reader.append(body)
    arity = m.MessagePackZeroCopyDecoder.array(_reader)?
    let version = m.MessagePackZeroCopyDecoder.uint(_reader)?
    if version != _ReceiverProtocol.version() then error end
    kind = m.MessagePackZeroCopyDecoder.uint(_reader)?
    session = m.MessagePackZeroCopyDecoder.uint(_reader)?
    if session == 0 then error end

  fun finish() ? =>
    if _reader.size() != 0 then error end

  fun ref uint(): U64 ? => m.MessagePackZeroCopyDecoder.uint(_reader)?

  // The reader returns views. A retained ID, name or digest must not keep
  // the entire receive buffer alive.
  fun ref fixed(size: USize): _Bytes ? =>
    let bytes = m.MessagePackZeroCopyDecoder.byte_array(_reader)?
    if bytes.size() != size then error end
    bytes.clone()

  fun ref name(): String ? =>
    let bytes = m.MessagePackZeroCopyDecoder.byte_array(_reader)?
    if (bytes.size() == 0) or (bytes.size() > _Limits.bytes()) then error end
    String.from_array(bytes.clone())

  fun ref receipt(binding: _LedgerBinding): _LedgerReceipt ? =>
    let r = _receipt(binding)?
    if r.epoch >= session then error end
    r

  fun ref current(binding: _LedgerBinding, cp: U64): _LedgerReceipt ? =>
    let r = _receipt(binding)?
    if (r.epoch != session) or (r.cp_id != cp) then error end
    r

  fun ref terminal(binding: _LedgerBinding): (_LedgerReceipt | None) ? =>
    if _reader.peek_u8()? == 0xc0 then
      m.MessagePackZeroCopyDecoder.nil(_reader)?
    else
      let r = _receipt(binding)?
      if r.epoch > session then error end
      r
    end

  fun ref positive(): U64 ? =>
    let n = uint()?
    if n == 0 then error end
    n

  fun ref payload(): _Bytes ? =>
    let bytes = m.MessagePackZeroCopyDecoder.byte_array(_reader)?
    if bytes.size() > _Limits.bytes() then error end
    bytes

  fun ref _receipt(binding: _LedgerBinding): _LedgerReceipt ? =>
    if m.MessagePackZeroCopyDecoder.array(_reader)? != 7 then error end
    let epoch = uint()?
    let cp = uint()?
    let base = uint()?
    let prior = fixed(32)?
    let position = uint()?
    let count = uint()?
    let digest = fixed(32)?
    let r =
      _LedgerReceipt(binding, epoch, cp, base, prior, position, count, digest)
    if not r.valid() then error end
    r

  fun ref optional(binding: _LedgerBinding): (_LedgerReceipt | None) ? =>
    if _reader.peek_u8()? == 0xc0 then
      m.MessagePackZeroCopyDecoder.nil(_reader)?
    else
      receipt(binding)?
    end

  fun ref successor(binding: _LedgerBinding): _LedgerNext ? =>
    match uint()?
    | 0 => m.MessagePackZeroCopyDecoder.nil(_reader)?
    | 1 => _LedgerPrepared(receipt(binding)?)
    | 2 => _LedgerAborted(receipt(binding)?)
    else error
    end

  fun ref reason(): _ReceiverReason ? =>
    match uint()?
    | 1 => _LedgerMismatch
    | 2 => _LedgerStale
    | 3 => _LedgerConflict
    | 4 => _ReceiverStorageFailure
    | 5 => _LedgerExhausted
    | 6 => _LedgerInvalid
    | 7 => _LedgerDiverged
    else error
    end
