use c = "collections"

class _ReplayCount[A: Any val, B: Any val, S: Any ref]
  is (_Step[A] & _FinalWindow & _StateSlot)
  let _key: KeyExtractor[A]
  let _agg: Aggregation[A, B, S]
  let _stage: _GroupStage
  let _clock: _FrameTime
  let _codec: StateCodec[S]
  embed _revision: _SlotRevision = _SlotRevision
  embed _output: _WindowOutput[B]
  embed _states: c.Map[String, _Counting[A, B, S]] =
    c.Map[String, _Counting[A, B, S]]
  embed _order: Array[_Counting[A, B, S]] = Array[_Counting[A, B, S]]
  var _watermark: U64 = 0
  var _index: USize = 0
  var _final: Bool = false
  var _keys: (USize | None) = None
  var _pending: ((String, USize) | None) = None

  new create(
    key: KeyExtractor[A],
    agg: Aggregation[A, B, S],
    stage: _GroupStage,
    clock: _FrameTime,
    dest: _Step[B],
    codec: StateCodec[S])
  =>
    _key = key
    _agg = agg
    _stage = stage
    _clock = clock
    _output = _WindowOutput[B](dest)
    _codec = codec

  fun key_counts(out: Array[USize] iso): Array[USize] iso^ =>
    out.push(size())
    _output.key_counts(consume out)

  fun position(): USize => _stage.position
  fun name(): String => _stage.name
  fun schema(): String => _stage.schema
  fun limit(): USize => _stage.limit()
  fun key_limit(): USize => _stage.keys
  fun size(): USize => _order.size()
  fun interval(): U64 => 5_000_000_000
  fun finalized(): Bool => _final

  fun ref apply(input: A, frame: U64): _Result =>
    let key = _key(input)
    if key.size() > _Limits.bytes() then
      return _StageLabel(position(), name()) + "key too large"
    end
    let state =
      try _states(key)?
      else
        if size() >= key_limit() then
          return _StageLabel(position(), name()) + "key limit " +
            key_limit().string()
        end
        _add(_Counting[A, B, S](key.clone(), _agg))
      end
    _revision.value = _revision.value + 1
    // A later frame can advance the source watermark and stop at a filter.
    _watermark = _clock.watermark
    _output.input(frame, state(input, _stage.count, _clock.event))

  fun ref _add(state: _Counting[A, B, S]): _Counting[A, B, S] =>
    _order.push(state)
    _states.insert(state.key(), state)
    state

  fun ref sweep(now: U64, ending: Bool) =>
    if (not ending) or _final then _Unreachable() end
    _revision.value = _revision.value + 1
    _index = if _stage.count == 1 then 0 else size() end

  fun ref pull(): (_Result | None) =>
    _revision.value = _revision.value + 1
    if _index == 0 then
      _final = true
      return None
    end
    // Match the reverse order of the plain count window's first sweep.
    _index = _index - 1
    try _output.swept(_order(_index)?.flush(_watermark))
    else _Unreachable()
    end

  fun entries(): _SlotEntries =>
    _GroupEntries[A, B, S](
      _order, _clock, _watermark, _final, _codec, _revision)

  fun restored(): Bool => (_keys is size()) and (_pending is None)

  fun ref load(key: String, data: _Bytes): (_SlotLoadError | None) =>
    if key.size() > _Limits.bytes() then return _SlotKeyTooLarge end
    if data.size() > _Limits.bytes() then return _SlotValueTooLarge end
    _revision.value = _revision.value + 1
    try
      match \exhaustive\ (_keys, _pending)
      | (None, None) =>
        if (key.size() != 0) or (data.size() != 25) then error end
        if data(0)? > 1 then error end
        _final = data(0)? == 1
        _clock.watermark = _number(data, 1)?
        _watermark = _number(data, 9)?
        let count = _number(data, 17)?
        if (_watermark > _clock.watermark) or (_final and (count != 0)) or
          ((not _final) and (count == 0) and (_watermark != 0))
        then error end
        if count > key_limit().u64() then return _SlotKeyLimit end
        _keys = count.usize()
      | (let keys: USize, None) =>
        if (size() >= keys) or (data.size() != 8) then error end
        if _stage.collect and (key != _CollectKey[A].value()) then error end
        if _states.contains(key) then return _SlotDuplicateKey end
        let n = _number(data, 0)?
        if n >= _stage.count.u64() then error end
        _pending = (key, n.usize())
      | (_, (let stored: String, let n: USize)) =>
        if key.size() != 0 then error end
        let acc = _codec.decode(data)?
        _add(_Counting[A, B, S].restored(stored, _agg, acc, n))
        _pending = None
      end
      None
    else _SlotDecodeFailed
    end

  fun _number(data: _Bytes, offset: USize): U64 ? =>
    let raw = data.read_u64(offset)?
    ifdef littleendian then raw.bswap() else raw end
