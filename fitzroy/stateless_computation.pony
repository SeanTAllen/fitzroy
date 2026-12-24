interface val StatelessComputation[A: Any val, B: Any val]
  """
  Produce zero or more values for one input. The worker finishes all
  downstream processing for each value before it requests the next one.
  """
  fun name(): String
    """
    Identify this computation in diagnostics.
    """

  fun apply(input: A): Iterator[B] ?
    """
    Return a fresh iterator for this input. Return an empty iterator to
    skip the input. An error here or in next() stops the run. Each call
    to has_next() and next() must return control to the worker.
    """
