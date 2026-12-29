class val RangeWindowsBuilder
  """
  Build range windows in nanoseconds. Each option returns a new builder.
  """
  let _width: U64
  let _slide: U64
  let _delay: U64
  let _aligned: Bool
  let _policy: LateDataPolicyValue

  new val _create(
    width: U64,
    slide: U64,
    delay: U64,
    align: Bool = false,
    policy: LateDataPolicyValue = _DropLate)
  =>
    _width = width
    _slide = slide
    _delay = delay
    _aligned = align
    _policy = policy

  fun with_slide(slide: U64): RangeWindowsBuilder =>
    """
    Set the time between starts. Supply a positive slide no greater
    than the range. A shorter slide makes successive windows overlap.
    """
    RangeWindowsBuilder._create(_width, slide, _delay, _aligned, _policy)

  fun with_delay(delay: U64): RangeWindowsBuilder =>
    """
    Wait for late arrivals before closing a window. Fitzroy rounds
    the delay up to a whole number of slides. For plain TCP the sweep
    interval is twice the sum of the range and the requested delay.
    That sum must not exceed U64.max_value() / 4. Replay uses no timer sweeps.
    """
    RangeWindowsBuilder._create(_width, _slide, delay, _aligned, _policy)

  fun with_late_data_policy(policy: LateDataPolicyValue): RangeWindowsBuilder =>
    """
    Return a new builder with this policy and the current alignment.
    Use the returned builder to keep the change.
    """
    RangeWindowsBuilder._create(_width, _slide, _delay, _aligned, policy)

  fun aligned(): RangeWindowsBuilder =>
    """
    Start each key's first window at its first watermark minus the
    rounded delay. By default a random offset moves the start back by
    up to 80 percent of the range. The start cannot precede zero.
    """
    RangeWindowsBuilder._create(_width, _slide, _delay, true, _policy)

  fun unaligned(): RangeWindowsBuilder =>
    """
    Restore the default random offset for each key.
    """
    RangeWindowsBuilder._create(_width, _slide, _delay, false, _policy)

  fun over[A: Any val, B: Any val, S: Any ref](agg: Aggregation[A, B, S])
    : RangeWindows[A, B, S]
  =>
    """
    Apply agg to each window. Pass the result to a keyed pipeline.
    """
    RangeWindows[A, B, S]._create(
      _width, _slide, _delay, _aligned, agg, _policy)
