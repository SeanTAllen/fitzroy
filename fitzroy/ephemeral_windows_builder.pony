class val EphemeralWindowsBuilder
  """
  Build a window for a short-lived key. Every option returns a new
  builder. By default the delay is zero and the worker drops late events.
  """
  let _trigger: U64
  let _post: U64
  let _delay: U64
  let _policy: EphemeralLateDataPolicyValue

  new val _create(
    trigger: U64,
    post: U64,
    delay: U64 = 0,
    policy: EphemeralLateDataPolicyValue = _DropLate)
  =>
    _trigger = trigger
    _post = post
    _delay = delay
    _policy = policy

  fun with_delay(delay: U64): EphemeralWindowsBuilder =>
    """
    Replace the delay in nanoseconds. The sweep interval equals the
    trigger range plus this delay and cannot exceed U64.max_value() / 2.
    Plain TCP flushes after two idle intervals. Replay skips sweeps
    until END.
    """
    EphemeralWindowsBuilder._create(_trigger, _post, delay, _policy)

  fun with_late_data_policy(policy: EphemeralLateDataPolicyValue)
    : EphemeralWindowsBuilder
  =>
    """
    Drop events after the trigger or aggregate each one separately.
    A retained key has no open window for late placements.
    """
    EphemeralWindowsBuilder._create(_trigger, _post, _delay, policy)

  fun over[A: Any val, B: Any val, S: Any ref](agg: Aggregation[A, B, S])
    : EphemeralWindows[A, B, S]
  =>
    """
    Apply agg to each window. Pass the result to a keyed pipeline.
    """
    EphemeralWindows[A, B, S]._create(_trigger, _post, _delay, _policy, agg)
