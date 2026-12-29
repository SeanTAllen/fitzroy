class _Tumbling[A: Any val, B: Any val, S: Any ref]
  let _key: String
  let _width: U64
  let _agg: Aggregation[A, B, S]
  let _identity: S
  var _pane: S
  var _empty: Bool = true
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

  fun ref apply(input: A, event: U64, watermark: U64): (B | None) =>
    _highest = _highest.max(event)
    // A message in the closing pane contributes to its result. A
    // message past the end must wait until the pane has advanced.
    let deferred = (event >= _start) and ((event - _start) >= _width)
    if (not deferred) and (event >= _start) then _update(input) end
    let result = advance(watermark)
    if deferred and (event >= _start) then _update(input) end
    result

  fun ref _update(input: A) =>
    if _empty then
      _pane = _agg.initial_accumulator()
      _empty = false
    end
    _agg.update(input, _pane)

  fun ref advance(watermark: U64): (B | None) =>
    if (watermark < _start) or ((watermark - _start) < _width) then
      return None
    end
    let last = (_start + _width) - 1
    // With a single pane and no delay Wallaroo skips the gap after
    // the first trigger. The next pane begins at the watermark.
    _start = watermark
    if _empty then return _agg.output(_key, last, _identity) end
    _empty = true
    let result = _agg.combine(_identity, _pane)
    _pane = _identity
    _agg.output(_key, last, result)

  fun ref flush(): (B | None) =>
    advance(_highest + _width)
