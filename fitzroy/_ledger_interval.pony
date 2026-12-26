primitive _LedgerRecord
  // Sequence, input frame, ordinal within the frame and payload length.
  fun header_size(): U64 => 28

primitive _LedgerClosed
primitive _LedgerOrder
primitive _LedgerQuota

type _LedgerIntervalError is
  (_LedgerClosed | _LedgerOrder | _LedgerQuota | _MeasureError)

class _LedgerInterval
  let _base: U64
  var _remaining: U64
  var _count: U64 = 0
  var _frame: U64
  var _ordinal: U64 = 0
  var _closed: Bool = false

  new create(base: U64, quota: U64) =>
    _base = base
    _remaining = quota
    _frame = base

  fun ref add(
    sequence: U64,
    frame: U64,
    ordinal: U64,
    payload: Array[ByteSeq] val)
    : (USize, (_LedgerIntervalError | None))
  =>
    if _closed then return (0, _LedgerClosed) end
    _closed = true
    try
      let expected = if frame == _frame then _ordinal +? 1 else U64(1) end
      if (sequence != (_count +? 1)) or (frame <= _base) or (frame < _frame) or
        (ordinal != expected)
      then
        return (0, _LedgerOrder)
      end
    else return (0, _LedgerOrder)
    end
    (let bytes, _, let problem) = _Measure.check(payload)
    match problem
    | let err: _MeasureError => return (0, err)
    end
    try
      _remaining = _remaining -? (_LedgerRecord.header_size() + bytes.u64())
    else return (0, _LedgerQuota)
    end
    _frame = frame
    _ordinal = ordinal
    _count = sequence
    _closed = false
    (bytes, None)

  fun ref finish(position: U64): ((U64, U64) | _LedgerClosed | _LedgerOrder) =>
    if _closed then return _LedgerClosed end
    _closed = true
    // Filtered inputs can advance the checkpoint beyond the last result.
    if (position <= _base) or (position < _frame) then return _LedgerOrder end
    (position, _count)
