class _Tumbling[A: Any val, B: Any val, S: Any ref]
  let _key: String
  let _width: U64
  let _agg: Aggregation[A, B, S]
  let _identity: S
  // initial_accumulator returns a fresh object. Only an empty pane
  // shares the identity accumulator.
  var _pane: S
  var _start: U64
  var _highest: U64

  new create(
    key: String,
    windows: RangeWindows[A, B, S],
    watermark: U64,
    offset: U64)
  =>
    _key = key
    _width = windows._range()
    _agg = windows._aggregation()
    _identity = _agg.initial_accumulator()
    _pane = _identity
    _start = watermark - offset.min(watermark)
    _highest = watermark

  fun ref apply(
    input: A,
    event: U64,
    watermark: U64,
    policy: LateDataPolicyValue)
    : ((B | None), (B | None))
  =>
    _highest = _highest.max(event)
    // An event in the closing pane contributes to its result. Check
    // the others against the start that survives the watermark jump.
    let current = (event >= _start) and ((event - _start) < _width)
    if current then _update(input) end
    let result = advance(watermark)
    if current then return (result, None) end
    if event >= _start then
      _update(input)
    else
      match \exhaustive\ policy
      | _DropLate => None
      | _PlaceLate => _update(input)
      | _FireLate =>
        return (result, _FireLate.output[A, B, S](_agg, _key, event, input))
      end
    end
    (result, None)

  fun ref _update(input: A) =>
    if _pane is _identity then
      _pane = _agg.initial_accumulator()
    end
    _agg.update(input, _pane)

  fun ref advance(watermark: U64): (B | None) =>
    if (watermark < _start) or ((watermark - _start) < _width) then
      return None
    end
    // With a single pane and no delay Wallaroo skips the gap after
    // the first trigger. The next pane begins at the watermark.
    _close((_start + _width) - 1, watermark)

  fun ref _close(last: U64, next_start: U64): (B | None) =>
    _start = next_start
    if _pane is _identity then return _agg.output(_key, last, _identity) end
    let result = _agg.combine(_identity, _pane)
    _pane = _identity
    _agg.output(_key, last, result)

  fun ref flush(): (B | None) =>
    if (_pane is _identity) or (_highest >= _start) then
      return advance(_highest + _width)
    end
    // Only late placements populated this pane. The usual flush
    // watermark falls short, and the start can already be U64.max.
    let room = U64.max_value() - _start
    _close(_start + (_width - 1).min(room), _start + _width.min(room))
