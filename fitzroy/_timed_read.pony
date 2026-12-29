use time = "time"

primitive _WallTime
  fun event_time_ns(input: Any val): U64 =>
    (let seconds, let nanos) = time.Time.now()
    (seconds.u64() * 1_000_000_000) + nanos.u64()

// The driver finishes every descendant of a frame before reading another.
class _FrameTime
  var event: U64 = 0
  var watermark: U64 = 0

  fun ref stamp(ts: U64) =>
    event = ts
    watermark = watermark.max(ts)

class _TimedRead[A: Any val] is _Step[_Bytes]
  let _handler: SourceHandler[A]
  let _dest: _Step[A]
  let _clock: _FrameTime
  let _timestamp: EventTime[A]

  new create(handler: SourceHandler[A], dest: _Step[A], clock: _FrameTime) =>
    _handler = handler
    _dest = dest
    _clock = clock
    _timestamp =
      match handler
      | let extract: EventTime[A] => extract
      else _WallTime
      end

  fun key_counts(out: Array[USize] iso): Array[USize] iso^ =>
    _dest.key_counts(consume out)

  fun ref apply(input: _Bytes, frame: U64): _Result =>
    try
      let decoded = _handler.decode(input)?
      _clock.stamp(_timestamp.event_time_ns(decoded))
      _dest(decoded, frame)
    else
      "input / decode failed"
    end
