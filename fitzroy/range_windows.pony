class val RangeWindows[A: Any val, B: Any val, S: Any ref]
  is Windows[A, B, S]
  """
  A reusable definition for a keyed aggregation. Each run creates its
  own windows.
  """
  let _width: U64
  let _slide: U64
  let _delay: U64
  let _aligned: Bool
  let _late: LateDataPolicyValue
  let _agg: Aggregation[A, B, S]

  new val _create(
    width: U64,
    slide: U64,
    delay: U64,
    align: Bool,
    agg: Aggregation[A, B, S],
    late: LateDataPolicyValue)
  =>
    _width = width
    _slide = slide
    _delay = delay
    _aligned = align
    _agg = agg
    _late = late

  fun _policy(): LateDataPolicyValue => _late

  fun _range(): U64 => _width
  fun _timing(): _WindowTiming => _WindowTiming(_width, _slide, _delay)

  fun _align(): Bool => _aligned
  fun _aggregation(): Aggregation[A, B, S] => _agg

  fun _issue(): (String | None) =>
    if (_width == 0) or (_width > (U64.max_value() / 4)) then
      "invalid window range"
    elseif (_slide == 0) or (_slide > _width) then
      "invalid window slide"
    elseif _delay > ((U64.max_value() / 4) - _width) then
      "invalid window delay"
    end

  fun val _step(
    key: KeyExtractor[A],
    limit: USize,
    label: String,
    clock: _FrameTime,
    dest: _Step[B])
    : (_Step[A] & _WindowControl)
  =>
    if (_slide == _width) and (_delay == 0) then
      _WindowStep[A, B, S](key, this, limit, label, clock, dest)
    else
      _SlidingStep[A, B, S](key, this, _timing(), limit, label, clock, dest)
    end
