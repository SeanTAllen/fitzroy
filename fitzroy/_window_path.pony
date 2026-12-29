class val _WindowPath[A: Any val, B: Any val, S: Any ref] is _Path[B]
  let _path: _Path[A]
  let _key: KeyExtractor[A]
  let _windows: Windows[A, B, S]
  let _limit: USize
  let _codec: (StateCodec[S] | None)
  let _scope: _Scope

  new val create(
    path: _Path[A],
    key: KeyExtractor[A],
    windows: Windows[A, B, S],
    limit: USize,
    codec: (StateCodec[S] | None) = None,
    scope: _Scope = _Global)
  =>
    _path = path
    _key = key
    _windows = windows
    _limit = limit
    _codec = codec
    _scope = scope

  fun address(): String => _path.address()
  fun service(): U16 => _path.service()
  fun framing(): _Framing ? => _path.framing()?
  fun source_desc(): _SourceDesc ? => _path.source_desc()?

  fun partitions(state: Array[USize], stateless: Array[USize]) =>
    _path.partitions(state, stateless)
    state.push(position())

  fun windowed(): Bool => true
  fun position(): USize => _path.position() + 1

  fun _label(): String =>
    _StageLabel(position(), _windows._aggregation().name())

  fun issue(): (String | None) =>
    match _path.issue()
    | let reason: String => return reason
    end
    if _path.windowed() then
      _label() + "only one window stage is supported"
    elseif _limit == 0 then
      _label() + "max_keys must be positive"
    else
      match _windows._issue()
      | let reason: String => _label() + reason
      end
    end

  fun describe(coverage: _Coverage): String =>
    _label() + "windows require one worker"

  fun checkpoint(stages: Array[_CheckpointStage]): (String | None) =>
    match _path.checkpoint(stages)
    | let reason: String => return reason
    end
    if _scope is _WorkerLocal then
      return _label() + _WorkerLocal.unsupported[A](_key)
    end
    match _windows
    | let w: RangeWindows[A, B, S] =>
      if not w._align() then
        return _label() + "replay requires aligned windows"
      end
    | let _: (CountWindows[A, B, S] | EphemeralWindows[A, B, S]) => None
    else
      return _label() + "unsupported replay window"
    end
    try
      let replay = _path.source_desc()? as _ReplaySourceDesc
      if not replay.timed then return _label() + "missing event time" end
    else return _label() + "expected replay source"
    end
    match _codec
    | let codec: StateCodec[S] =>
      let schema = codec.schema()
      if schema.size() == 0 then
        return _label() + "empty state codec schema"
      end
      match _windows
      | let w: RangeWindows[A, B, S] => stages.push(_stage(w, schema))
      | let w: CountWindows[A, B, S] => stages.push(_groups(w, schema))
      | let w: EphemeralWindows[A, B, S] =>
        stages.push(
          w._stage(position(), _limit, schema, _key is _CollectKey[A]))
      else _Unreachable()
      end
      None
    else _label() + "missing state codec"
    end

  fun _groups(w: CountWindows[A, B, S], schema: String): _GroupStage =>
    _GroupStage(
      position(),
      w._aggregation().name(),
      _limit,
      schema,
      w._trigger(),
      _key is _CollectKey[A])

  fun _stage(w: RangeWindows[A, B, S], schema: String): _PaneStage =>
    _PaneStage(
      position(),
      w._aggregation().name(),
      _limit,
      schema,
      w._timing(),
      w._policy(),
      _key is _CollectKey[A])

  fun val bind(
    dest: _Step[B],
    cut: (_Cut | None) = None,
    slots: _SlotBinding = None,
    clock: (_FrameTime | None) = None)
    : _Head
  =>
    let stamp: _FrameTime = _FrameTime
    match (slots, _windows, _codec)
    | (let list: Array[_StateSlot], let w: EphemeralWindows[A, B, S],
      let codec: StateCodec[S]) =>
      let stage =
        w._stage(position(), _limit, codec.schema(), _key is _CollectKey[A])
      let session = w._step(_key, _limit, _label(), stamp, dest)
      let live = _ReplayEphemeral[A, B, S](_key, session, stage, stamp, codec)
      let head = _path.bind(live, cut, slots, stamp)
      list.push(live)
      return _WindowHead(head, live)
    | (let list: Array[_StateSlot], let w: CountWindows[A, B, S],
      let codec: StateCodec[S]) =>
      let live =
        _ReplayCount[A, B, S](
          _key,
          w._aggregation(),
          _groups(w, codec.schema()),
          stamp,
          dest,
          codec)
      let head = _path.bind(live, cut, slots, stamp)
      list.push(live)
      return _WindowHead(head, live)
    | (let list: Array[_StateSlot], let w: RangeWindows[A, B, S],
      let codec: StateCodec[S]) =>
      let live =
        _ReplayWindow[A, B, S](
          _key, w, _stage(w, codec.schema()), stamp, dest, codec)
      let head = _path.bind(live, cut, slots, stamp)
      list.push(live)
      return _WindowHead(head, live)
    end
    let step = _windows._step(_key, _limit, _label(), stamp, dest)
    _WindowHead(_path.bind(step where clock = stamp), step)

  fun val before(
    cut: _Cut,
    slots: (Array[_StateSlot] | None) = None,
    epoch: (U64 | None) = None)
    : _Head ?
  =>
    error

  fun val after(
    cut: _Cut,
    dest: _Step[B],
    slots: (Array[_StateSlot] | None) = None,
    base_frame: U64 = 0,
    expected_epoch: (U64 | None) = None)
    : _Inbound ?
  =>
    error
