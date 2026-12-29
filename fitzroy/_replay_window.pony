use c = "collections"

class _ReplayWindow[A: Any val, B: Any val, S: Any ref]
  is (_Step[A] & _FinalWindow & _StateSlot)
  let _key: KeyExtractor[A]
  let _windows: RangeWindows[A, B, S]
  let _stage: _PaneStage
  let _clock: _FrameTime
  let _codec: StateCodec[S]
  embed _revision: _SlotRevision = _SlotRevision
  embed _pending: _PaneWork[A, B, S]
  embed _output: _WindowOutput[B]
  embed _states: c.Map[String, _Sliding[A, B, S]] =
    c.Map[String, _Sliding[A, B, S]]
  embed _order: Array[_Sliding[A, B, S]] = Array[_Sliding[A, B, S]]
  var _index: USize = 0
  var _final: Bool = false
  var _keys: (USize | None) = None
  var _remaining: U64 = 0
  var _minimum: U64 = 0

  new create(
    key: KeyExtractor[A],
    windows: RangeWindows[A, B, S],
    stage: _PaneStage,
    clock: _FrameTime,
    dest: _Step[B],
    codec: StateCodec[S])
  =>
    _key = key
    _windows = windows
    _stage = stage
    _clock = clock
    _output = _WindowOutput[B](dest)
    _codec = codec
    _pending = _PaneWork[A, B, S](_revision)

  fun key_counts(out: Array[USize] iso): Array[USize] iso^ =>
    out.push(_states.size())
    _output.key_counts(consume out)

  fun position(): USize => _stage.position
  fun name(): String => _stage.name
  fun schema(): String => _stage.schema
  fun limit(): USize => _stage.limit()
  fun key_limit(): USize => _stage.keys
  fun size(): USize => _order.size()
  fun interval(): U64 => _stage.timing.interval
  fun finalized(): Bool => _final

  fun _error(reason: String): String => _StageLabel(position(), name()) + reason

  fun ref apply(input: A, frame: U64): _Result =>
    let watermark = _clock.watermark
    if watermark > (U64.max_value() - _stage.timing.horizon) then
      return _error("timestamp out of range")
    end
    let key = _key(input)
    if key.size() > _Limits.bytes() then return _error("key too large") end
    let state =
      try _states(key)?
      else
        if size() >= _stage.keys then
          return _error("key limit " + _stage.keys.string())
        end
        _add(key.clone(), watermark)
      end
    _revision.value = _revision.value + 1
    _pending(
      state.receive(
        input, _clock.event, watermark, _windows._policy(), _output, frame))

  fun ref _add(key: String, highest: U64): _Sliding[A, B, S] =>
    let state = _Sliding[A, B, S](key, _windows, _stage.timing, highest, 0)
    _order.push(state)
    _states.insert(key, state)
    state

  fun ref sweep(now: U64, ending: Bool) =>
    if (not ending) or _final then _Unreachable() end
    _revision.value = _revision.value + 1
    _index = 0

  fun ref pull(): (_Result | None) =>
    _revision.value = _revision.value + 1
    if _index == size() then
      _final = true
      return None
    end
    try
      let state = _order(_index)?
      _index = _index + 1
      _pending(state.swept(_clock.watermark, true, _output))
    else _Unreachable()
    end

  fun entries(): _SlotEntries =>
    _PaneEntries[A, B, S](_order, _clock, _final, _codec, _revision)

  fun restored(): Bool =>
    (_keys is size()) and (_remaining == 0)

  fun ref load(key: String, data: _Bytes): (_SlotLoadError | None) =>
    _revision.value = _revision.value + 1
    try
      match _keys
      | None =>
        if (key.size() != 0) or (data.size() != 17) then error end
        if data(0)? > 1 then error end
        _final = data(0)? == 1
        _clock.watermark = _number(data, 1)?
        let count = _number(data, 9)?
        if _final and (count != 0) then error end
        if count > _stage.keys.u64() then return _SlotKeyLimit end
        _keys = count.usize()
      | let count: USize if _remaining == 0 =>
        if (size() >= count) or (data.size() != 24) then error end
        if _stage.collect and (key != _CollectKey[A].value()) then error end
        if _states.contains(key) then return _SlotDuplicateKey end
        let start = _number(data, 0)?
        let highest = _number(data, 8)?
        let panes = _number(data, 16)?
        let timing = _stage.timing
        if (highest > _clock.watermark) or
          (highest > (U64.max_value() - timing.horizon)) or
          (start > _clock.watermark) or
          (start > (U64.max_value() - timing.horizon)) or
          (highest >= (start + timing.horizon)) or
          ((highest < start) and (panes > 0) and
            (_windows._policy() isnt _PlaceLate)) or
          (panes > timing.slots)
        then error end
        _add(key, highest).start = start
        _remaining = panes
        _minimum = start
      else
        if key.size() != 8 then error end
        let state = _order(size() - 1)?
        let start = _number(key.array(), 0)?
        let distance = start - state.start
        if (start < state.start) or (distance >= state.timing.horizon) or
          ((distance % state.timing.pane) != 0) or
          (start > state.highest().max(state.start))
        then error end
        if start < _minimum then error end
        let acc = _codec.decode(data)?
        match \exhaustive\ state.panes
        | let ring: _Ring[A, B, S] => ring.restore(start, acc)?
        | let tree: _Panes[A, B, S] => tree.restore(start, acc)
        end
        _minimum = start + state.timing.pane
        _remaining = _remaining - 1
      end
      None
    else _SlotDecodeFailed
    end

  fun _number(data: _Bytes, offset: USize): U64 ? =>
    let raw = data.read_u64(offset)?
    ifdef littleendian then raw.bswap() else raw end

// Closing a window can change its panes long after the input step returns.
// The driver finishes one closure before starting the next.
class _PaneWork[A: Any val, B: Any val, S: Any ref] is _Pending
  let _revision: _SlotRevision
  var _active: (_Closing[A, B, S] | None) = None

  new create(revision: _SlotRevision) => _revision = revision

  fun ref apply(result: _Result): _Result =>
    match result
    | let closing: _Closing[A, B, S] =>
      _active = closing
      this
    else result
    end

  fun ref pull(): (_Result | None) =>
    match _active
    | let closing: _Closing[A, B, S] =>
      _revision.value = _revision.value + 1
      let result = closing.pull()
      if result is None then _active = None end
      result
    end
