class val CountWindows[A: Any val, B: Any val, S: Any ref]
  is Windows[A, B, S]
  """
  Count updates in arrival order. A full group uses the last update's
  timestamp. A partial group uses the last watermark at the stage.
  Count windows accept out-of-order events and never call combine.
  Replay closes partial groups only at END. Plain TCP also closes
  partial groups on each five-second sweep.
  """
  let _count: USize
  let _agg: Aggregation[A, B, S]

  new val _create(count: USize, agg: Aggregation[A, B, S]) =>
    _count = count
    _agg = agg

  fun _trigger(): USize => _count

  fun _aggregation(): Aggregation[A, B, S] => _agg

  fun _issue(): (String | None) =>
    if _count == 0 then "window count must be positive" end

  fun val _step(
    key: KeyExtractor[A],
    limit: USize,
    label: String,
    clock: _FrameTime,
    dest: _Step[B])
    : (_Step[A] & _WindowControl)
  =>
    _CountStep[A, B, S](key, _agg, _count, limit, label, clock, dest)
