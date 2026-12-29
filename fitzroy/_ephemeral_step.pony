use c = "collections"
use time = "time"

// S can be any ref. The marker needs the same capability for matching.
class _Triggered

class _Ephemeral[S: Any ref]
  let key: String
  let start: U64
  var prev: (_Ephemeral[S] | None) = None
  var next: (_Ephemeral[S] | None) = None
  // After the trigger, keep only the key and its timing information.
  var acc: (S | _Triggered)

  new create(key': String, first: U64, initial: (S | _Triggered)) =>
    key = key'
    start = first
    acc = initial

class _EphemeralStep[A: Any val, B: Any val, S: Any ref]
  is (_Step[A] & _WindowControl)
  let _key: KeyExtractor[A]
  let _agg: Aggregation[A, B, S]
  let _trigger: U64
  let _post: U64
  let _interval: U64
  let _policy: EphemeralLateDataPolicyValue
  let _limit: USize
  let _label: String
  let _clock: _FrameTime
  embed _done: _Triggered = _Triggered
  embed _output: _WindowOutput[B]
  embed _states: c.Map[String, _Ephemeral[S]] = c.Map[String, _Ephemeral[S]]
  var _first: (_Ephemeral[S] | None) = None
  var _last: (_Ephemeral[S] | None) = None
  // A sweep has checked every key before this one. All have triggered.
  var _unchecked: (_Ephemeral[S] | None) = None
  var _cursor: (_Ephemeral[S] | None) = None
  var _watermark: U64 = 0
  var _heard: U64 = 0
  var _checked: U64 = 0
  var _flush: Bool = false

  new create(
    key: KeyExtractor[A],
    agg: Aggregation[A, B, S],
    trigger: U64,
    post: U64,
    delay: U64,
    policy: EphemeralLateDataPolicyValue,
    limit: USize,
    label: String,
    clock: _FrameTime,
    dest: _Step[B])
  =>
    _key = key
    _agg = agg
    _trigger = trigger
    _post = post
    _interval = trigger + delay
    _policy = policy
    _limit = limit
    _label = label
    _clock = clock
    _output = _WindowOutput[B](dest)

  fun key_counts(out: Array[USize] iso): Array[USize] iso^ =>
    out.push(_states.size())
    _output.key_counts(consume out)

  fun interval(): U64 => _interval

  fun ref apply(input: A, frame: U64): _Result =>
    accept(input, frame, time.Time.nanos())

  fun ref accept(input: A, frame: U64, now: U64): _Result =>
    keyed(input, frame, now, _key(input))

  fun ref keyed(input: A, frame: U64, now: U64, key: String): _Result =>
    _heard = now
    _watermark = _clock.watermark
    let state =
      try _states(key)?
      else
        if _states.size() >= _limit then
          return _label + "key limit " + _limit.string()
        end
        let stored: String val = key.clone()
        append(stored, _watermark, _agg.initial_accumulator())
      end

    let late =
      match \exhaustive\ state.acc
      | let done: _Triggered =>
        if _policy is _FireLate then
          _FireLate.output[A, B, S](_agg, state.key, _clock.event, input)
        end
      | let acc: S =>
        _agg.update(input, acc)
        None
      end
    let closed = _check(state, false)
    _output.input(frame, if late is None then closed else late end)

  fun size(): USize => _states.size()
  fun first(): (_Ephemeral[S] box | None) => _first
  fun contains(key: String): Bool => _states.contains(key)

  fun ref triggered(key: String, start: U64) =>
    append(key, start, _done)

  fun ref append(key: String, start: U64, initial: (S | _Triggered))
    : _Ephemeral[S]
  =>
    let fresh = _Ephemeral[S](key, start, initial)
    fresh.prev = _last
    match _last
    | let tail: _Ephemeral[S] => tail.next = fresh
    else _first = fresh
    end
    _last = fresh
    if _unchecked is None then _unchecked = fresh end
    _states.insert(key, fresh)

  fun ref sweep(now: U64, ending: Bool) =>
    _flush = ending or ((now - _heard) >= (_interval * 2))
    // At the same watermark, new keys are still at age zero and
    // previously checked keys cannot cross either boundary.
    if _flush or (_checked != _watermark) then
      _cursor = _first
    end

  fun ref pull(): (_Result | None) =>
    // Expiry follows creation order. Once the oldest remaining key
    // is too young to expire, skip the rest of the triggered prefix.
    if (not _flush) and (_cursor isnt _unchecked) then
      match _cursor
      | let head: _Ephemeral[S] =>
        if ((_watermark - head.start) - _trigger) < _post then
          _cursor = _unchecked
        end
      end
    end
    match _cursor
    | let state: _Ephemeral[S] =>
      // A later key starts at the same or a later watermark.
      if _flush or ((_watermark - state.start) > _trigger) then
        _cursor = state.next
        if state is _unchecked then _unchecked = _cursor end
        return _output.swept(_check(state, _flush))
      end
      _cursor = None
    end
    _checked = _watermark
    None

  fun ref _check(state: _Ephemeral[S], flush: Bool): (B | None) =>
    let elapsed = _watermark - state.start
    // Even with zero retention, equality cannot remove an open key.
    if (not flush) and (elapsed <= _trigger) then return None end
    let result =
      match \exhaustive\ state.acc = _done
      | let done: _Triggered => None
      | let acc: S =>
        let stamp = if flush then U64.max_value() else _watermark end
        _agg.output(state.key, stamp, acc)
      end
    if flush or ((elapsed - _trigger) >= _post) then _remove(state) end
    result

  fun ref _remove(state: _Ephemeral[S]) =>
    try
      _states.remove(state.key)?
    else _Unreachable()
    end
    if state is _unchecked then _unchecked = state.next end
    match state.prev
    | let prev: _Ephemeral[S] => prev.next = state.next
    else _first = state.next
    end
    match state.next
    | let next: _Ephemeral[S] => next.prev = state.prev
    else _last = state.prev
    end
