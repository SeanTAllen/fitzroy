class val RangeWindows[A: Any val, B: Any val, S: Any ref]
  """
  A reusable definition for a keyed aggregation. Each run creates its
  own windows.
  """
  let _width: U64
  let _aligned: Bool
  let _agg: Aggregation[A, B, S]

  new val _create(width: U64, align: Bool, agg: Aggregation[A, B, S]) =>
    _width = width
    _aligned = align
    _agg = agg

  fun _range(): U64 => _width
  fun _align(): Bool => _aligned
  fun _aggregation(): Aggregation[A, B, S] => _agg
