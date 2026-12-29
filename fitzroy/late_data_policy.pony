primitive _DropLate

primitive _FireLate
  fun output[A: Any val, B: Any val, S: Any ref](
    agg: Aggregation[A, B, S],
    key: String,
    event: U64,
    input: A)
    : (B | None)
  =>
    let single = agg.initial_accumulator()
    agg.update(input, single)
    agg.output(key, event, single)

primitive _PlaceLate

type EphemeralLateDataPolicyValue is (_DropLate | _FireLate)
  """
  A policy for a window that can close without a successor.
  Range windows also accept these policies.
  """

type LateDataPolicyValue is (EphemeralLateDataPolicyValue | _PlaceLate)
  """
  A LateDataPolicy choice for RangeWindowsBuilder.with_late_data_policy.
  """

primitive LateDataPolicy
  """
  Choose how to handle an event before a range window's start or
  after an ephemeral window triggers. The policy applies even when
  output returns None for the window.
  """
  fun drop(): EphemeralLateDataPolicyValue =>
    """
    Ignore the late event. This is the default.
    """
    _DropLate

  fun fire_per_message(): EphemeralLateDataPolicyValue =>
    """
    Aggregate the late event by itself. Use its original timestamp
    for output after all results from windows that close now.
    """
    _FireLate

  fun place_in_oldest_window(): LateDataPolicyValue =>
    """
    Add the late event to the first pane of the oldest window
    that remains open after the worker checks the watermark.
    """
    _PlaceLate
