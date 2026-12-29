interface val Aggregation[A: Any val, B: Any val, S: Any ref]
  """
  Aggregate inputs for one key at a time. Each window owns its state.
  """
  fun name(): String
    """
    Identify this aggregation in diagnostics.
    """

  fun initial_accumulator(): S
    """
    Return a fresh accumulator that acts as the identity for combine.
    """

  fun update(input: A, acc: S)
    """
    Add one input to the accumulator.
    """

  fun combine(left: box->S, right: box->S): S
    """
    Return a fresh accumulator for both inputs. Fitzroy can group
    partial results in different ways. Use an associative operation
    if the result must be independent of the grouping.
    """

  fun output(key: String, window_end_ts: U64, acc: box->S): (B | None)
    """
    Return a result or None to skip this window. The timestamp is the
    last nanosecond in the window. An empty window uses the identity.
    """
