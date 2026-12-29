class val RangeWindows[A: Any val, B: Any val, S: Any ref]
  is Windows[A, B, S]
  """
  A reusable definition for a keyed aggregation. Each run creates its
  own windows.
  """
  let _width: U64
  let _aligned: Bool
  let _late: LateDataPolicyValue
  let _agg: Aggregation[A, B, S]

  new val _create(
    width: U64,
    align: Bool,
    agg: Aggregation[A, B, S],
    late: LateDataPolicyValue)
  =>
    _width = width
    _aligned = align
    _agg = agg
    _late = late

  fun _policy(): LateDataPolicyValue => _late

  fun _range(): U64 => _width
  fun _align(): Bool => _aligned
  fun _aggregation(): Aggregation[A, B, S] => _agg

  fun _issue(): (String | None) =>
    if (_width == 0) or (_width > (U64.max_value() / 4)) then
      "invalid window range"
    end

  fun val _step(
    key: KeyExtractor[A],
    limit: USize,
    label: String,
    clock: _FrameTime,
    dest: _Step[B])
    : (_Step[A] & _WindowControl)
  =>
    _WindowStep[A, B, S](key, this, limit, label, clock, dest)
