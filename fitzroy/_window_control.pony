use c = "collections"
use random = "random"
use time = "time"

interface ref _WindowControl is _Pending
  fun interval(): U64
  fun ref sweep(now: U64, ending: Bool)

class _WindowHead is _Head
  let _head: _Head
  let control: _WindowControl

  new create(head: _Head, windows: _WindowControl) =>
    _head = head
    control = windows

  fun key_counts(out: Array[USize] iso): Array[USize] iso^ =>
    _head.key_counts(consume out)

  fun ref apply(input: _Bytes, frame: U64): _Result => _head(input, frame)

class _WindowStep[A: Any val, B: Any val, S: Any ref]
  is (_Step[A] & _WindowControl)
  let _key: KeyExtractor[A]
  let _windows: RangeWindows[A, B, S]
  let _limit: USize
  let _label: String
  let _clock: _FrameTime
  embed _output: _WindowOutput[B]
  embed _random: random.Rand = random.Rand(time.Time.nanos())
  embed _states: c.Map[String, _Tumbling[A, B, S]] =
    c.Map[String, _Tumbling[A, B, S]]
  var _watermark: U64 = 0
  var _heard: U64 = 0
  var _flush: Bool = false
  var _flushed: Bool = false
  var _keys: (Iterator[_Tumbling[A, B, S]] | None) = None

  new create(
    key: KeyExtractor[A],
    windows: RangeWindows[A, B, S],
    limit: USize,
    label: String,
    clock: _FrameTime,
    dest: _Step[B])
  =>
    _key = key
    _windows = windows
    _limit = limit
    _label = label
    _clock = clock
    _output = _WindowOutput[B](dest)

  fun key_counts(out: Array[USize] iso): Array[USize] iso^ =>
    out.push(_states.size())
    _output.key_counts(consume out)

  fun interval(): U64 => _windows._range() * 2

  fun ref apply(input: A, frame: U64): _Result =>
    accept(input, frame, time.Time.nanos())

  fun ref accept(input: A, frame: U64, now: U64): _Result =>
    _flushed = false
    _heard = now
    _watermark = _clock.watermark
    if _watermark > (U64.max_value() - _windows._range()) then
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
          stored, _Tumbling[A, B, S](stored, _windows, _watermark, offset))
      end
    (let closed, let late) =
      state(input, _clock.event, _watermark, _windows._policy())
    if late is None then _output.input(frame, closed)
    elseif closed is None then _output.input(frame, late)
    else _WindowPair[B](_output, frame, closed, late)
    end

  fun ref sweep(now: U64, ending: Bool) =>
    _flush = ending or ((now - _heard) >= (interval() * 2))
    if not _flushed then _keys = _states.values() end

  fun ref pull(): (_Result | None) =>
    match _keys
    | let keys: Iterator[_Tumbling[A, B, S]] =>
      if not keys.has_next() then
        _flushed = _flush
        _keys = None
        return None
      end
      try
        let state = keys.next()?
        _output.swept(
          if _flush then state.flush() else state.advance(_watermark) end)
      else _Unreachable()
      end
    else None
    end

// A downstream stage can own a live iterator. Let the driver drain it
// and acknowledge its writes before dispatching the late result.
class _WindowPair[B: Any val] is _Pending
  let _output: _WindowOutput[B]
  let _frame: U64
  let _closed: (B | None)
  let _late: (B | None)
  var _index: USize = 0

  new create(
    output: _WindowOutput[B],
    frame: U64,
    closed: (B | None),
    late: (B | None))
  =>
    _output = output
    _frame = frame
    _closed = closed
    _late = late

  fun ref pull(): (_Result | None) =>
    _index = _index + 1
    match _index
    | 1 => _output.input(_frame, _closed)
    | 2 => _output.input(_frame, _late)
    end
