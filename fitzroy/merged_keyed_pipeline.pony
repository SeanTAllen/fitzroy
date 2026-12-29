class val MergedKeyedPipeline[A: Any val, B: Any val, R: SourceMode = Plain]
  """
  Two keyed inputs that need a shared state computation.
  """
  let _left: KeyedPipeline[A, R]
  let _right: KeyedPipeline[B, R]

  new val _create(left: KeyedPipeline[A, R], right: KeyedPipeline[B, R]) =>
    _left = left
    _right = right

  fun to[C: Any val, S: Any ref](
    computation: StateComputation[(A | B), C, S],
    max_keys: USize)
    : MergedPipeline[C, R]
  =>
    """
    Process values from either input. Limit both inputs to a combined
    total of max_keys distinct keys. Zero prevents startup. A new key beyond
    the limit stops the run before the computation creates its state.
    """
    MergedPipeline[C, R]._create(
      _KeyedMerge[A, B, C, S, R](_left, _right, computation, max_keys))
