class val CountWindowsBuilder
  """
  Group up to count updates per key. A timer or the end of input
  can close a group before it reaches count.
  """
  let _count: USize

  new val _create(count: USize) => _count = count

  fun over[A: Any val, B: Any val, S: Any ref](agg: Aggregation[A, B, S])
    : CountWindows[A, B, S]
  =>
    """
    Apply agg to each group. Pass the result to a keyed pipeline.
    """
    CountWindows[A, B, S]._create(_count, agg)
