class _ReplayEphemeral[A: Any val, B: Any val, S: Any ref]
  is (_Step[A] & _FinalWindow & _StateSlot)
  let _key: KeyExtractor[A]
  let _step: _EphemeralStep[A, B, S]
  let _stage: _EphemeralStage
  let _clock: _FrameTime
  let _codec: StateCodec[S]
  embed _revision: _SlotRevision = _SlotRevision
  var _final: Bool = false
  var _keys: (USize | None) = None
  var _pending: (String | None) = None
  var _start: U64 = 0

  new create(
    key: KeyExtractor[A],
    step: _EphemeralStep[A, B, S],
    stage: _EphemeralStage,
    clock: _FrameTime,
    codec: StateCodec[S])
  =>
    _key = key
    _step = step
    _stage = stage
    _clock = clock
    _codec = codec

  fun key_counts(out: Array[USize] iso): Array[USize] iso^ =>
    _step.key_counts(consume out)

  fun position(): USize => _stage.position
  fun name(): String => _stage.name
  fun schema(): String => _stage.schema
  fun limit(): USize => _stage.limit()
  fun key_limit(): USize => _stage.keys
  fun size(): USize => _step.size()
  fun interval(): U64 => _step.interval()
  fun finalized(): Bool => _final

  fun ref apply(input: A, frame: U64): _Result =>
    let key = _key(input)
    if key.size() > _Limits.bytes() then
      return _StageLabel(position(), name()) + "key too large"
    end
    _revision.value = _revision.value + 1
    _step.keyed(input, frame, 0, key)

  fun ref sweep(now: U64, ending: Bool) =>
    if (not ending) or _final then _Unreachable() end
    _revision.value = _revision.value + 1
    _step.sweep(now, true)

  fun ref pull(): (_Result | None) =>
    _revision.value = _revision.value + 1
    let result = _step.pull()
    if result is None then _final = true end
    result

  fun entries(): _SlotEntries =>
    _EphemeralEntries[S](
      _step.first(), size(), _clock, _final, _codec, _revision)

  fun restored(): Bool => (_keys is size()) and (_pending is None)

  fun ref load(key: String, data: _Bytes): (_SlotLoadError | None) =>
    if key.size() > _Limits.bytes() then return _SlotKeyTooLarge end
    if data.size() > _Limits.bytes() then return _SlotValueTooLarge end
    _revision.value = _revision.value + 1
    try
      match \exhaustive\ (_keys, _pending)
      | (None, None) =>
        if (key.size() != 0) or (data.size() != 17) then error end
        if data(0)? > 1 then error end
        _final = data(0)? == 1
        _clock.watermark = _number(data, 1)?
        let count = _number(data, 9)?
        if _final and (count != 0) then error end
        if count > key_limit().u64() then return _SlotKeyLimit end
        _keys = count.usize()
      | (let keys: USize, None) =>
        if (size() >= keys) or (data.size() != 9) then error end
        if _stage.collect and (key != _CollectKey[A].value()) then error end
        if _step.contains(key) then return _SlotDuplicateKey end
        let start = _number(data, 0)?
        if (start < _start) or (start > _clock.watermark) then error end
        _start = start
        match data(8)?
        | 0 => _pending = key
        | 1 =>
          // Another key can advance the clock beyond this key's removal
          // time. Only an update to this key checks that boundary.
          if (_stage.post <= 1) or
            ((_clock.watermark - start) <= _stage.trigger)
          then error end
          _step.triggered(key, start)
        else error
        end
      | (_, let stored: String) =>
        if key.size() != 0 then error end
        _step.append(stored, _start, _codec.decode(data)?)
        _pending = None
      end
      None
    else _SlotDecodeFailed
    end

  fun _number(data: _Bytes, offset: USize): U64 ? =>
    let raw = data.read_u64(offset)?
    ifdef littleendian then raw.bswap() else raw end
