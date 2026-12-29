interface val Aggregation[A: Any val, B: Any val, S: Any ref]
  """
  Aggregate inputs for one key at a time. Overlapping windows
  share the accumulators for the panes they have in common.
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
    Return a result or None to skip this window. Range windows use
    the last nanosecond in the window and the identity for an empty
    window. A flush after late placements can cap the last nanosecond
    at U64.max_value(). With fire_per_message, Fitzroy calls output
    separately for each late event at its original time. It skips combine.
    Ephemeral windows use the triggering watermark or U64.max_value()
    for idle and end-of-input flushes. They never call combine.
    Count windows use the last event time for a full group
    or the stage watermark for a partial group. Timestamps can repeat
    or decrease. To identify a partial group, count updates in acc.
    """
