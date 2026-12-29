use buffered = "buffered"

class _GroupEntries[A: Any val, B: Any val, S: Any ref] is _CountEntries
  let _states: Array[_Counting[A, B, S]] box
  let _revision: _SlotRevision box
  let _expected: U64
  let _clock: _FrameTime box
  let _source: U64
  let _watermark: U64
  let _keys: USize
  let _final: Bool
  let _codec: StateCodec[S]
  let _empty: _SinkBuffers = []
  var _header: Bool = false
  var _index: USize = 0
  var _value: Bool = false

  new create(
    states: Array[_Counting[A, B, S]] box,
    clock: _FrameTime box,
    watermark: U64,
    finished: Bool,
    codec: StateCodec[S],
    revision: _SlotRevision box)
  =>
    _states = states
    _revision = revision
    _expected = revision.value
    _clock = clock
    _source = clock.watermark
    _watermark = watermark
    _final = finished
    _keys = if finished then 0 else states.size() end
    _codec = codec

  fun _changed(): Bool =>
    (_revision.value != _expected) or (_clock.watermark != _source)

  fun ref count_step(position: U64): (USize | _SlotOrderError | None) =>
    if _changed() then return _SlotOrderError end
    if position == 0 then
      _header = true
      return 0
    end
    if _keys > (USize.max_value() / 2) then return _SlotOrderError end
    1 + (2 * _keys)

  fun ref next()
    : (String, Array[ByteSeq] val,
      (_SlotEntryError | _SlotEnd | _SlotSkip | None))
  =>
    if _changed() then return ("", _empty, _SlotOrderError) end
    if not _header then
      _header = true
      let w = buffered.Writer
      w.u8(if _final then 1 else 0 end)
      w.u64_be(_source)
      w.u64_be(_watermark)
      w.u64_be(_keys.u64())
      return ("", w.done(), None)
    end
    if _index == _keys then return ("", _empty, _SlotEnd) end
    let state =
      try _states(_index)?
      else return ("", _empty, _SlotOrderError)
      end
    if not _value then
      _value = true
      let w = buffered.Writer
      w.u64_be(state.size().u64())
      return (state.key(), w.done(), None)
    end
    let chunks =
      try _codec.encode(state.accumulator(), buffered.Writer)?
      else return ("", _empty, _SlotEncodeFailed)
      end
    (_, _, let issue) = _Measure.check(chunks)
    match \exhaustive\ issue
    | _MeasureTooManyBuffers => return ("", _empty, _SlotTooManyBuffers)
    | _MeasureRecordTooLarge => return ("", _empty, _SlotValueTooLarge)
    | None => None
    end
    _value = false
    _index = _index + 1
    ("", chunks, None)
