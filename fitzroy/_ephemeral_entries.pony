use buffered = "buffered"

class _EphemeralEntries[S: Any ref] is _CountEntries
  let _revision: _SlotRevision box
  let _expected: U64
  let _clock: _FrameTime box
  let _source: U64
  let _keys: USize
  let _final: Bool
  let _codec: StateCodec[S]
  let _empty: _SinkBuffers = []
  var _count: USize = 1
  var _scan: (_Ephemeral[S] box | None)
  var _next: (_Ephemeral[S] box | None)
  var _header: Bool = false
  var _value: Bool = false

  new create(
    first: (_Ephemeral[S] box | None),
    keys: USize,
    clock: _FrameTime box,
    finished: Bool,
    codec: StateCodec[S],
    revision: _SlotRevision box)
  =>
    _scan = first
    _next = first
    _revision = revision
    _expected = revision.value
    _clock = clock
    _source = clock.watermark
    _final = finished
    _keys = keys
    _codec = codec

  fun _changed(): Bool =>
    (_revision.value != _expected) or (_clock.watermark != _source)

  fun ref count_step(position: U64): (USize | _SlotOrderError | None) =>
    if _changed() then return _SlotOrderError end
    if position == 0 then
      _header = true
      _next = None
      return 0
    end
    match _scan
    | let state: _Ephemeral[S] box =>
      let n: USize =
        match state.acc
        | let _: _Triggered box => 1
        else 2
        end
      if _count > (USize.max_value() - n) then return _SlotOrderError end
      _count = _count + n
      _scan = state.next
      None
    else _count
    end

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
      w.u64_be(_keys.u64())
      return ("", w.done(), None)
    end
    match _next
    | let state: _Ephemeral[S] box =>
      if not _value then
        let w = buffered.Writer
        w.u64_be(state.start)
        match state.acc
        | let _: _Triggered box =>
          w.u8(1)
          _next = state.next
        else
          w.u8(0)
          _value = true
        end
        return (state.key, w.done(), None)
      end
      let chunks =
        try _codec.encode(state.acc as S box, buffered.Writer)?
        else return ("", _empty, _SlotEncodeFailed)
        end
      (_, _, let issue) = _Measure.check(chunks)
      match \exhaustive\ issue
      | _MeasureTooManyBuffers => return ("", _empty, _SlotTooManyBuffers)
      | _MeasureRecordTooLarge => return ("", _empty, _SlotValueTooLarge)
      | None => None
      end
      _value = false
      _next = state.next
      ("", chunks, None)
    else ("", _empty, _SlotEnd)
    end
