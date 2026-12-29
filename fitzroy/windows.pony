trait val Windows[A: Any val, B: Any val, S: Any ref]
  """
  A reusable window definition for KeyedPipeline.to_window. Build it
  with Fitzroy.range_windows, Fitzroy.count_windows or
  Fitzroy.ephemeral_windows and over.
  """
  fun _aggregation(): Aggregation[A, B, S]
  fun _issue(): (String | None)

  fun val _step(
    key: KeyExtractor[A],
    limit: USize,
    label: String,
    clock: _FrameTime,
    dest: _Step[B])
    : (_Step[A] & _WindowControl)
