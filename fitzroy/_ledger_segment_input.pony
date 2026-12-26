use crypto = "crypto"

class val _ProvisionalRecord
  let sequence: U64
  let frame: U64
  let ordinal: U64
  let payload: _Bytes

  new val create(
    sequence': U64,
    frame': U64,
    ordinal': U64,
    payload': _Bytes)
  =>
    sequence = sequence'
    frame = frame'
    ordinal = ordinal'
    payload = payload'

// Records and header fields remain provisional until next returns a receipt.
class _SegmentReader
  let _input: _ImageInput
  let _header: _SegmentHeader
  let _expected: (_LedgerReceipt | None)
  let _digest: crypto.Digest
  embed _interval: _LedgerInterval
  var _closed: Bool = false
  var _failure: (_SegmentError | None) = None

  new _create(
    input: _ImageInput,
    header: _SegmentHeader,
    expected: (_LedgerReceipt | None),
    digest: crypto.Digest)
  =>
    _input = input
    _header = header
    _expected = expected
    _digest = digest
    // A lower quota for new output must preserve access to old segments.
    _interval = _LedgerInterval(header.base, U64.max_value())

  fun epoch(): U64 => _header.epoch
  fun cp_id(): U64 => _header.cp_id

  fun ref next(): (_ProvisionalRecord | _LedgerReceipt | _SegmentError) =>
    if _closed then return _LedgerClosed end
    _closed = true
    try
      let sequence = _u64(_take(8)?, 0)
      if sequence == 0 then return _finish()? end
      let meta = _take(20)?
      let frame = _u64(meta, 0)
      let ordinal = _u64(meta, 8)
      let size = _length(meta)
      if size > _Limits.bytes() then return _MeasureRecordTooLarge end
      let payload = _take(size)?
      (_, let failure) = _interval.add(sequence, frame, ordinal, [payload])
      match failure
      | let err: _LedgerIntervalError => return err
      end
      _closed = false
      _ProvisionalRecord(sequence, frame, ordinal, payload)
    else
      match \exhaustive\ _failure
      | let err: _SegmentError => err
      | None =>
        _Unreachable()
        _LedgerInvalid
      end
    end

  fun ref _finish(): (_LedgerReceipt | _SegmentError) ? =>
    let trailer = _take(16)?
    let position = _u64(trailer, 0)
    let count = _u64(trailer, 8)
    match \exhaustive\ _interval.finish(position)
    | let err: (_LedgerOrder | _LedgerClosed) => return err
    | (_, let total: U64) =>
      if total != count then return _LedgerInvalid end
    end
    let sum = try _digest.final()? else return _SegmentDigestError end
    if not _DigestBytes.equal(sum, _read(32)?) then return _LedgerMismatch end
    match _ExactRead.eof(_input)
    | _ImageInvalid => return _LedgerInvalid
    | _ImageIOError => return _SegmentIOError
    end
    let receipt = _header.receipt(position, count, sum)
    if not receipt.valid() then return _LedgerInvalid end
    match _expected
    | let expected: _LedgerReceipt =>
      if not receipt.matches(expected) then return _LedgerMismatch end
    end
    receipt

  fun ref _take(size: USize): _Bytes ? =>
    let bytes = _read(size)?
    if size > 0 then
      try _digest.append(bytes)?
      else
        _failure = _SegmentDigestError
        error
      end
    end
    bytes

  fun ref _read(size: USize): _Bytes ? =>
    match \exhaustive\ _ExactRead(_input, size)
    | let data: _Bytes => data
    | _ImageInvalid =>
      _failure = _LedgerInvalid
      error
    | _ImageIOError =>
      _failure = _SegmentIOError
      error
    end

  fun _length(bytes: _Bytes): USize =>
    try
      let raw = bytes.read_u32(16)?
      (ifdef littleendian then raw.bswap() else raw end).usize()
    else
      _Unreachable()
      0
    end

  fun _u64(bytes: _Bytes, offset: USize): U64 =>
    try
      let raw = bytes.read_u64(offset)?
      ifdef littleendian then raw.bswap() else raw end
    else
      _Unreachable()
      0
    end
