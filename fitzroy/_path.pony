primitive _BoundKeys
type _SlotBinding is (Array[_StateSlot] | _BoundKeys | None)

// Bind from the sink back to preserve the input type of each step.
interface val _Path[A: Any val]
  fun address(): String
  fun service(): U16
  fun framing(): _Framing ?
  fun source_desc(): _SourceDesc ?
  fun issue(): (String | None)
  fun position(): USize
  fun partitions(state: Array[USize], stateless: Array[USize])
  fun windowed(): Bool
  fun describe(coverage: _Coverage): (String | None)
  fun checkpoint(stages: Array[_CheckpointStage]): (String | None)

  // Passing slots to bind, before, or after appends keyed slots in
  // pipeline order, enforces the 1 MiB key limit, and clones each
  // newly stored key. Use _BoundKeys to apply the same key rules
  // without collecting slots.
  fun val bind(
    dest: _Step[A],
    cut: (_Cut | None) = None,
    slots: _SlotBinding = None,
    clock: (_FrameTime | None) = None)
    : _Head

  fun val before(
    cut: _Cut,
    slots: (Array[_StateSlot] | None) = None,
    epoch: (U64 | None) = None)
    : _Head ?

  fun val after(
    cut: _Cut,
    dest: _Step[A],
    slots: (Array[_StateSlot] | None) = None,
    base_frame: U64 = 0,
    expected_epoch: (U64 | None) = None)
    : _Inbound ?

primitive _SourceEdges
  fun describe[A: Any val](coverage: _Coverage): (String | None) =>
    coverage.raw(_Body)
    if not coverage.add[A](0, _Decoded) then "input / missing codec" end

  fun before[A: Any val](
    path: _Path[A],
    cut: _Cut,
    slots: (Array[_StateSlot] | None),
    epoch: (U64 | None))
    : _Head ?
  =>
    match cut.edge.kind
    | _Body => _Pack[_Bytes](cut.edge where epoch = epoch)?
    | _Decoded =>
      path.bind(_Pack[A](cut.edge where epoch = epoch)?, cut, slots)
    else error
    end

  fun after[A: Any val](
    path: _Path[A],
    cut: _Cut,
    dest: _Step[A],
    slots: (Array[_StateSlot] | None),
    base_frame: U64,
    expected_epoch: (U64 | None))
    : _Inbound ?
  =>
    match cut.edge.kind
    | _Body =>
      _Unpack[_Bytes](
        cut, path.bind(dest, cut, slots), base_frame, expected_epoch)?
    | _Decoded => _Unpack[A](cut, dest, base_frame, expected_epoch)?
    else error
    end

class val _Start[A: Any val] is _Path[A]
  let _input: TCPSourceConfig[A]

  new val create(input: TCPSourceConfig[A]) => _input = input

  fun address(): String => _input._address()
  fun service(): U16 => _input._service()
  fun framing(): _Framing ? => _input._framing()?

  fun source_desc(): _SourceDesc ? =>
    match \exhaustive\ _input._framing()?
    | None => _PlainU32
    | (let size: USize, _) => _PlainFramed(size)
    end

  fun issue(): (String | None) => None
  fun windowed(): Bool => false
  fun position(): USize => 0
  fun partitions(state: Array[USize], stateless: Array[USize]) => None

  fun describe(coverage: _Coverage): (String | None) =>
    _SourceEdges.describe[A](coverage)

  fun checkpoint(stages: Array[_CheckpointStage]): (String | None) => None

  fun val bind(
    dest: _Step[A],
    cut: (_Cut | None) = None,
    slots: _SlotBinding = None,
    clock: (_FrameTime | None) = None)
    : _Head =>
    match clock
    | let stamp: _FrameTime =>
      _TimedRead[A](_input._decode_with(), dest, stamp)
    else
      _Read[A](_input._decode_with(), dest)
    end

  fun val before(
    cut: _Cut,
    slots: (Array[_StateSlot] | None) = None,
    epoch: (U64 | None) = None)
    : _Head ?
  =>
    _SourceEdges.before[A](this, cut, slots, epoch)?

  fun val after(
    cut: _Cut,
    dest: _Step[A],
    slots: (Array[_StateSlot] | None) = None,
    base_frame: U64 = 0,
    expected_epoch: (U64 | None) = None)
    : _Inbound ?
  =>
    _SourceEdges.after[A](this, cut, dest, slots, base_frame, expected_epoch)?

class val _ReplayStart[A: Any val] is _Path[A]
  let _input: ReplaySourceConfig[A]

  new val create(input: ReplaySourceConfig[A]) => _input = input

  fun address(): String => _input._address()
  fun service(): U16 => _input._service()
  fun framing(): _Framing => None

  fun source_desc(): _SourceDesc =>
    let timed =
      match _input._decode_with()
      | let _: EventTime[A] => true
      else false
      end
    _ReplaySourceDesc(_input._stream_id(), timed)

  fun issue(): (String | None) =>
    if _input._stream_id().size() == 0 then
      "empty stream id"
    elseif _input._stream_id().size() > _Limits.bytes() then
      "stream id too large"
    end

  fun windowed(): Bool => false
  fun position(): USize => 0
  fun partitions(state: Array[USize], stateless: Array[USize]) => None

  fun describe(coverage: _Coverage): (String | None) =>
    _SourceEdges.describe[A](coverage)

  fun checkpoint(stages: Array[_CheckpointStage]): (String | None) => None

  fun val bind(
    dest: _Step[A],
    cut: (_Cut | None) = None,
    slots: _SlotBinding = None,
    clock: (_FrameTime | None) = None)
    : _Head
  =>
    match clock
    | let stamp: _FrameTime => _TimedRead[A](_input._decode_with(), dest, stamp)
    else _Read[A](_input._decode_with(), dest)
    end

  fun val before(
    cut: _Cut,
    slots: (Array[_StateSlot] | None) = None,
    epoch: (U64 | None) = None)
    : _Head ?
  =>
    _SourceEdges.before[A](this, cut, slots, epoch)?

  fun val after(
    cut: _Cut,
    dest: _Step[A],
    slots: (Array[_StateSlot] | None) = None,
    base_frame: U64 = 0,
    expected_epoch: (U64 | None) = None)
    : _Inbound ?
  =>
    _SourceEdges.after[A](this, cut, dest, slots, base_frame, expected_epoch)?

class val _Via[A: Any val, B: Any val, S: Any ref] is _Path[B]
  let _path: _Path[A]
  let _key: KeyExtractor[A]
  let _computation: StateComputation[A, B, S]
  let _max: USize
  let _scope: _Scope
  let _state_codec: (StateCodec[S] | None)
  let _position: USize

  new val create(
    path: _Path[A],
    key': KeyExtractor[A],
    computation': StateComputation[A, B, S],
    max_keys: USize,
    state_codec': (StateCodec[S] | None) = None,
    scope: _Scope = _Global)
  =>
    _path = path
    _key = key'
    _computation = computation'
    _max = max_keys
    _scope = scope
    _state_codec = state_codec'
    _position = path.position() + 1

  fun address(): String => _path.address()
  fun service(): U16 => _path.service()
  fun framing(): _Framing ? => _path.framing()?
  fun source_desc(): _SourceDesc ? => _path.source_desc()?

  fun partitions(state: Array[USize], stateless: Array[USize]) =>
    _path.partitions(state, stateless)
    state.push(position())

  fun windowed(): Bool => _path.windowed()
  fun position(): USize => _position

  fun issue(): (String | None) =>
    match _path.issue()
    | let reason: String => reason
    else
      if _max == 0 then label() + "max_keys must be positive" end
    end

  fun label(): String =>
    _StageLabel(_position, _computation.name())

  fun describe(coverage: _Coverage): (String | None) =>
    match _path.describe(coverage)
    | let reason: String => return reason
    end
    let stage = _Computed(_computation.name(), _max, _scope, collects())
    if not (coverage.add[A](_position, _Selected) and
      coverage.add[B](_position, stage))
    then
      _StageLabel(_position, stage.name) + "missing codec"
    end

  fun checkpoint(stages: Array[_CheckpointStage]): (String | None) =>
    match _path.checkpoint(stages)
    | let reason: String => return reason
    end
    if _scope is _WorkerLocal then
      return label() + _WorkerLocal.unsupported[A](_key)
    end
    let stage_name = _computation.name()
    let codec =
      match _state_codec
      | let found: StateCodec[S] => found
      else return _StageLabel(_position, stage_name) + "missing state codec"
      end
    let schema = codec.schema()
    if schema.size() == 0 then
      return _StageLabel(_position, stage_name) + "empty state codec schema"
    end
    stages.push(_KeyedStage(_position, stage_name, _max, schema, collects()))
    None

  fun val bind(
    dest: _Step[B],
    cut: (_Cut | None) = None,
    slots: _SlotBinding = None,
    clock: (_FrameTime | None) = None)
    : _Head
  =>
    let keyed = _Keyed[A, B, S](this, dest, cut, slots isnt None)
    let head = _path.bind(keyed, cut, slots, clock)
    match slots
    | let list: Array[_StateSlot] => list.push(keyed)
    end
    head

  fun val before(
    cut: _Cut,
    slots: (Array[_StateSlot] | None) = None,
    epoch: (U64 | None) = None)
    : _Head ?
  =>
    if cut.edge.position != _position then
      return _path.before(cut, slots, epoch)?
    end
    match cut.edge.kind
    | _Selected =>
      // The receiver derives the collect key locally.
      let selector = if not collects() then _key end
      _path.bind(_Pack[A](cut.edge, selector, epoch)?, cut, slots)
    | let stage: _Computed =>
      bind(_Pack[B](cut.edge where epoch = epoch)?, cut, slots)
    else error
    end

  fun val after(
    cut: _Cut,
    dest: _Step[B],
    slots: (Array[_StateSlot] | None) = None,
    base_frame: U64 = 0,
    expected_epoch: (U64 | None) = None)
    : _Inbound ?
  =>
    if (cut.edge.position == _position) and cut.edge.computed() then
      return _Unpack[B](cut, dest, base_frame, expected_epoch)?
    end
    let keyed = _Keyed[A, B, S](this, dest, cut, slots isnt None)
    let inbound: _Inbound =
      if cut.edge.position != _position then
        _path.after(cut, keyed, slots, base_frame, expected_epoch)?
      elseif cut.edge.kind is _Selected then
        if collects() then _Unpack[A](cut, keyed, base_frame, expected_epoch)?
        else _Unpack[A].selected(cut, keyed, base_frame, expected_epoch)?
        end
      else error
      end
    match slots
    | let list: Array[_StateSlot] => list.push(keyed)
    end
    inbound

  fun collects(): Bool => _key is _CollectKey[A]
  fun key(input: A): String => _key(input)
  fun limit(): USize => _max
  fun computation(): StateComputation[A, B, S] => _computation
  fun state_codec(): (StateCodec[S] | None) => _state_codec

class val _Split[A: Any val, B: Any val] is _Path[B]
  let _path: _Path[A]
  let _computation: StatelessComputation[A, B]
  let _max: USize
  let _position: USize

  new val create(
    path: _Path[A],
    computation': StatelessComputation[A, B],
    max_outputs: USize)
  =>
    _path = path
    _computation = computation'
    _max = max_outputs
    _position = path.position() + 1

  fun address(): String => _path.address()
  fun service(): U16 => _path.service()
  fun framing(): _Framing ? => _path.framing()?
  fun source_desc(): _SourceDesc ? => _path.source_desc()?
  fun windowed(): Bool => _path.windowed()
  fun position(): USize => _position

  fun partitions(state: Array[USize], stateless: Array[USize]) =>
    _path.partitions(state, stateless)
    stateless.push(_position)

  fun issue(): (String | None) =>
    match _path.issue()
    | let reason: String => reason
    else
      if _max == 0 then label() + "max_outputs must be positive" end
    end

  fun label(): String =>
    _StageLabel(_position, _computation.name())

  fun describe(coverage: _Coverage): (String | None) =>
    match _path.describe(coverage)
    | let reason: String => return reason
    end
    let stage = _Computed(_computation.name(), _max)
    if not coverage.add[B](_position, stage) then
      _StageLabel(_position, stage.name) + "missing codec"
    end

  fun checkpoint(stages: Array[_CheckpointStage]): (String | None) =>
    match _path.checkpoint(stages)
    | let reason: String => return reason
    end
    stages.push(_StatelessStage(_position, _computation.name(), _max))
    None

  fun val bind(
    dest: _Step[B],
    cut: (_Cut | None) = None,
    slots: _SlotBinding = None,
    clock: (_FrameTime | None) = None)
    : _Head
  =>
    _path.bind(_Expand[A, B](this, dest, cut), cut, slots, clock)

  fun val before(
    cut: _Cut,
    slots: (Array[_StateSlot] | None) = None,
    epoch: (U64 | None) = None)
    : _Head ?
  =>
    if cut.edge.position != _position then
      return _path.before(cut, slots, epoch)?
    end
    if not cut.edge.computed() then error end
    bind(_Pack[B](cut.edge where epoch = epoch)?, cut, slots)

  fun val after(
    cut: _Cut,
    dest: _Step[B],
    slots: (Array[_StateSlot] | None) = None,
    base_frame: U64 = 0,
    expected_epoch: (U64 | None) = None)
    : _Inbound ?
  =>
    if cut.edge.position != _position then
      return _path.after(
        cut, _Expand[A, B](this, dest, cut), slots, base_frame, expected_epoch)?
    end
    if not cut.edge.computed() then error end
    _Unpack[B](cut, dest, base_frame, expected_epoch)?

  fun limit(): USize => _max
  fun computation(): StatelessComputation[A, B] => _computation

primitive _StageLabel
  fun apply(position: USize, name: String): String =>
    "stage " + position.string() + " / " + name + " / "
