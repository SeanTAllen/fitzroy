class val RangeWindowsBuilder
  """
  Build tumbling windows in nanoseconds. The slide equals the range.
  """
  let _width: U64
  let _aligned: Bool

  new val _create(width: U64, align: Bool = false) =>
    _width = width
    _aligned = align

  fun aligned(): RangeWindowsBuilder =>
    """
    Start each key's first window at the watermark when that key first
    arrives. By default the start moves back by a random offset of up
    to 80 percent of the range.
    """
    RangeWindowsBuilder._create(_width, true)

  fun unaligned(): RangeWindowsBuilder =>
    """
    Restore the default random offset for each key.
    """
    RangeWindowsBuilder._create(_width)

  fun over[A: Any val, B: Any val, S: Any ref](agg: Aggregation[A, B, S])
    : RangeWindows[A, B, S]
  =>
    """
    Apply agg to each window. Pass the result to a keyed pipeline.
    """
    RangeWindows[A, B, S]._create(_width, _aligned, agg)
