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

  // Derive the coordinates from accepted records so the worker and the
  // receiver use the same rule across fan-out and filtered frames.
  fun coordinates(frame: U64)
    : (U64, U64, (_LedgerOrder | _LedgerClosed | None))
  =>
    if _closed then return (0, 0, _LedgerClosed) end
    // Frame zero belongs to END. A single interval cannot mix END and DATA.
    if frame == 0 then
      if (_base == 0) or ((_count != 0) and (_frame != 0)) then
        return (0, 0, _LedgerOrder)
      end
    elseif (frame <= _base) or (frame < _frame) or
      ((_count != 0) and (_frame == 0))
    then
      return (0, 0, _LedgerOrder)
    end
    try
      let ordinal = if frame == _frame then _ordinal +? 1 else U64(1) end
      (_count +? 1, ordinal, None)
    else return (0, 0, _LedgerOrder)
    end

  fun ref add(
    sequence: U64,
    frame: U64,
    ordinal: U64,
    payload: Array[ByteSeq] val)
    : (USize, (_LedgerIntervalError | None))
  =>
    (let seq, let ord, let failure) = coordinates(frame)
    _closed = true
    match failure
    | let err: (_LedgerOrder | _LedgerClosed) => return (0, err)
    end
    if (sequence != seq) or (ordinal != ord) then return (0, _LedgerOrder) end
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
    if (position == 0) or (position < _frame) or (position < _base) or
      (_base == U64.max_value())
    then
      return _LedgerOrder
    end
    if (_count > 0) and ((position == _base) != (_frame == 0)) then
      return _LedgerOrder
    end
    (position, _count)
