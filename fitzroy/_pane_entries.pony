use buffered = "buffered"

class _PaneEntries[A: Any val, B: Any val, S: Any ref] is _CountEntries
  let _states: Array[_Sliding[A, B, S]] box
  let _revision: _SlotRevision box
  let _expected: U64
  let _clock: _FrameTime box
  let _watermark: U64
  let _keys: USize
  let _final: Bool
  let _codec: StateCodec[S]
  let _empty: _SinkBuffers = []
  var _count: USize = 1
  var _scanned: USize = 0
  embed _sizes: Array[USize] = Array[USize]
  var _header: Bool = false
  var _index: USize = 0
  var _left: USize = 0
  var _offset: U64 = 0
  var _leaf: (_Pane[S] box | None) = None

  new create(
    states: Array[_Sliding[A, B, S]] box,
    clock: _FrameTime box,
    finished: Bool,
    codec: StateCodec[S],
    revision: _SlotRevision box)
  =>
    _states = states
    _revision = revision
    _expected = revision.value
    _clock = clock
    _watermark = clock.watermark
    _final = finished
    _keys = if finished then 0 else states.size() end
    _codec = codec

  fun _changed(): Bool =>
    (_revision.value != _expected) or (_clock.watermark != _watermark)

  fun ref count_step(position: U64): (USize | _SlotOrderError | None) =>
    if _changed() then return _SlotOrderError end
    if position == 0 then
      _header = true
      return 0
    end
    try
      // Count sparse leaves here so ordinary updates need no counter.
      match _leaf
      | let leaf: _Pane[S] box =>
        let i = _scanned - 1
        _sizes(i)? = _sizes(i)? + 1
        _count = _count + 1
        _leaf = leaf.next
        return None
      end
      if _scanned == _keys then return _count end
      match \exhaustive\ _states(_scanned)?.panes
      | let ring: _Ring[A, B, S] box => _count = _count + ring.size()
      | let tree: _Panes[A, B, S] box =>
        if _scanned == 0 then _sizes.reserve(_keys) end
        _sizes.push(0)
        _leaf = tree.first
      end
      _count = _count + 1
      _scanned = _scanned + 1
    else _Unreachable()
    end
    None

  fun ref next()
    : (String, Array[ByteSeq] val,
      (_SlotEntryError | _SlotEnd | _SlotSkip | None))
  =>
    if _changed() then return ("", _empty, _SlotOrderError) end
    if not _header then
      _header = true
      let w = buffered.Writer
      w.u8(if _final then 1 else 0 end)
      w.u64_be(_watermark)
      w.u64_be(_keys.u64())
      return ("", w.done(), None)
    end
    try
      if _left == 0 then
        if _index == _keys then return ("", _empty, _SlotEnd) end
        let state = _states(_index)?
        _offset = 0
        match \exhaustive\ state.panes
        | let ring: _Ring[A, B, S] box => _left = ring.size()
        | let tree: _Panes[A, B, S] box =>
          _leaf = tree.first
          _left = _sizes(_index)?
        end
        _index = _index + 1
        let w = buffered.Writer
        w.u64_be(state.start)
        w.u64_be(state.highest())
        w.u64_be(_left.u64())
        return (state.key, w.done(), None)
      end
      let state = _states(_index - 1)?
      match \exhaustive\ state.panes
      | let ring: _Ring[A, B, S] box =>
        let start = state.start + _offset
        _offset = _offset + state.timing.pane
        match \exhaustive\ ring.saved(start)?
        | let _: _Vacant box => ("", _empty, _SlotSkip)
        | let acc: box->S => _encode(start, acc)
        end
      | let _: _Panes[A, B, S] box =>
        let leaf = _leaf as _Pane[S] box
        _leaf = leaf.next
        _encode(leaf.start, leaf.acc)
      end
    else ("", _empty, _SlotOrderError)
    end

  fun ref _encode(start: U64, acc: box->S)
    : (String, Array[ByteSeq] val, (_SlotEntryError | None))
  =>
    let chunks =
      try _codec.encode(acc, buffered.Writer)?
      else return ("", _empty, _SlotEncodeFailed)
      end
    (_, _, let issue) = _Measure.check(chunks)
    match \exhaustive\ issue
    | _MeasureTooManyBuffers => return ("", _empty, _SlotTooManyBuffers)
    | _MeasureRecordTooLarge => return ("", _empty, _SlotValueTooLarge)
    | None => None
    end
    _left = _left - 1
    let raw = ifdef littleendian then start.bswap() else start end
    let key: _Bytes = recover val Array[U8](8) .> push_u64(raw) end
    (String.from_array(key), chunks, None)
