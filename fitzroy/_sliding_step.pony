use c = "collections"
use random = "random"
use time = "time"

class _SlidingStep[A: Any val, B: Any val, S: Any ref]
  is (_Step[A] & _WindowControl)
  let _key: KeyExtractor[A]
  let _windows: RangeWindows[A, B, S]
  let _timing: _WindowTiming
  let _limit: USize
  let _label: String
  let _clock: _FrameTime
  embed _output: _WindowOutput[B]
  embed _random: random.Rand = random.Rand(time.Time.nanos())
  embed _states: c.Map[String, _Sliding[A, B, S]] =
    c.Map[String, _Sliding[A, B, S]]
  var _watermark: U64 = 0
  var _heard: U64 = 0
  var _flush: Bool = false
  var _flushed: Bool = false
  var _keys: (Iterator[_Sliding[A, B, S]] | None) = None

  new create(
    key: KeyExtractor[A],
    windows: RangeWindows[A, B, S],
    timing: _WindowTiming,
    limit: USize,
    label: String,
    clock: _FrameTime,
    dest: _Step[B])
  =>
    _key = key
    _windows = windows
    _timing = timing
    _limit = limit
    _label = label
    _clock = clock
    _output = _WindowOutput[B](dest)

  fun key_counts(out: Array[USize] iso): Array[USize] iso^ =>
    out.push(_states.size())
    _output.key_counts(consume out)

  fun interval(): U64 => _timing.interval

  fun ref apply(input: A, frame: U64): _Result =>
    accept(input, frame, time.Time.nanos())

  fun ref accept(input: A, frame: U64, now: U64): _Result =>
    _flushed = false
    _heard = now
    _watermark = _clock.watermark
    if _watermark > (U64.max_value() - _timing.horizon) then
      return _label + "timestamp out of range"
    end
    let key = _key(input)
    let state =
      try _states(key)?
      else
        if _states.size() >= _limit then
          return _label + "key limit " + _limit.string()
        end
        let stored: String val = key.clone()
        let offset: U64 =
          if _windows._align() then 0
          else ((_random.real() * 0.8) * _windows._range().f64()).u64()
          end
        _states.insert(
          stored,
          _Sliding[A, B, S](stored, _windows, _timing, _watermark, offset))
      end
    state.receive(
      input, _clock.event, _watermark, _windows._policy(), _output, frame)

  fun ref sweep(now: U64, ending: Bool) =>
    _flush = ending or ((now - _heard) >= (interval() * 2))
    if not _flushed then _keys = _states.values() end

  fun ref pull(): (_Result | None) =>
    match _keys
    | let keys: Iterator[_Sliding[A, B, S]] =>
      if not keys.has_next() then
        _flushed = _flush
        _keys = None
        return None
      end
      try
        let state = keys.next()?
        state.swept(_watermark, _flush, _output)
      else _Unreachable()
      end
    else None
    end
