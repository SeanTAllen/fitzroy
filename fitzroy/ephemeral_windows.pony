class val EphemeralWindows[A: Any val, B: Any val, S: Any ref]
  is Windows[A, B, S]
  """
  A reusable definition for short-lived keys. The update that passes
  the trigger contributes to the total. Further updates follow the
  late policy until the worker removes the key. The next update for
  that key starts a new window. Replay checks each key only on
  updates to that key and at END. An idle key still uses a slot.
  """
  let _trigger: U64
  let _post: U64
  let _delay: U64
  let _policy: EphemeralLateDataPolicyValue
  let _agg: Aggregation[A, B, S]

  new val _create(
    trigger: U64,
    post: U64,
    delay: U64,
    policy: EphemeralLateDataPolicyValue,
    agg: Aggregation[A, B, S])
  =>
    _trigger = trigger
    _post = post
    _delay = delay
    _policy = policy
    _agg = agg

  fun _aggregation(): Aggregation[A, B, S] => _agg

  fun _issue(): (String | None) =>
    let limit = U64.max_value() / 2
    if (_trigger == 0) or (_trigger > limit) then
      "invalid trigger range"
    elseif _delay > (limit - _trigger) then
      "invalid window delay"
    end

  fun _stage(position: USize, limit: USize, schema: String, collect: Bool)
    : _EphemeralStage
  =>
    _EphemeralStage(
      position,
      _agg.name(),
      limit,
      schema,
      _trigger,
      _post,
      _delay,
      _policy,
      collect)

  fun val _step(
    key: KeyExtractor[A],
    limit: USize,
    label: String,
    clock: _FrameTime,
    dest: _Step[B])
    : _EphemeralStep[A, B, S]
  =>
    _EphemeralStep[A, B, S](
      key, _agg, _trigger, _post, _delay, _policy, limit, label, clock, dest)
