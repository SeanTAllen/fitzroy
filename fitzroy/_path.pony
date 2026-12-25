// Bind from the sink back to preserve the input type of each step.
interface val _Path[A: Any val]
  fun address(): String
  fun service(): U16
  fun framing(): _Framing ?
  fun source_desc(): _SourceDesc ?
  fun issue(): (String | None)
  fun position(): USize
  fun describe(coverage: _Coverage): (String | None)
  fun checkpoint(stages: Array[_CheckpointStage]): (String | None)

  // Passing slots appends keyed slots in pipeline order, enforces the
  // 1 MiB key limit, and clones each newly stored key.
  fun val bind(
    dest: _Step[A],
    cut: (_Cut | None) = None,
    slots: (Array[_StateSlot] | None) = None)
    : _Head

  fun val before(cut: _Cut): _Head ?
  fun val after(cut: _Cut, dest: _Step[A]): _Inbound ?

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
  fun position(): USize => 0

  fun describe(coverage: _Coverage): (String | None) =>
    coverage.raw(_Body)
    if not coverage.add[A](0, _Decoded) then "input / missing codec" end

  fun checkpoint(stages: Array[_CheckpointStage]): (String | None) => None

  fun val bind(
    dest: _Step[A],
    cut: (_Cut | None) = None,
    slots: (Array[_StateSlot] | None) = None)
    : _Head =>
    _Read[A](_input._decode_with(), dest)

  fun val before(cut: _Cut): _Head ? =>
    match cut.edge.kind
    | _Body => _Pack[_Bytes](cut.edge)?
    | _Decoded => bind(_Pack[A](cut.edge)?, cut)
    else error
    end

  fun val after(cut: _Cut, dest: _Step[A]): _Inbound ? =>
    match cut.edge.kind
    | _Body => _Unpack[_Bytes](cut, bind(dest, cut))?
    | _Decoded => _Unpack[A](cut, dest)?
    else error
    end

class val _ReplayStart[A: Any val] is _Path[A]
  let _input: ReplaySourceConfig[A]

  new val create(input: ReplaySourceConfig[A]) => _input = input

  fun address(): String => _input._address()
  fun service(): U16 => _input._service()
  fun framing(): _Framing => None
  fun source_desc(): _SourceDesc => _ReplaySourceDesc(_input._stream_id())

  fun issue(): (String | None) =>
    if _input._stream_id().size() == 0 then
      "empty stream id"
    elseif _input._stream_id().size() > _Limits.bytes() then
      "stream id too large"
    end

  fun position(): USize => 0

  fun describe(coverage: _Coverage): (String | None) =>
    "input / replay source does not support two workers"

  fun checkpoint(stages: Array[_CheckpointStage]): (String | None) => None

  fun val bind(
    dest: _Step[A],
    cut: (_Cut | None) = None,
    slots: (Array[_StateSlot] | None) = None)
    : _Head
  =>
    _Read[A](_input._decode_with(), dest)

  fun val before(cut: _Cut): _Head ? => error
  fun val after(cut: _Cut, dest: _Step[A]): _Inbound ? => error

class val _Via[A: Any val, B: Any val, S: Any ref] is _Path[B]
  let _path: _Path[A]
  let _key: KeyExtractor[A]
  let _computation: StateComputation[A, B, S]
  let _max: USize
  let _state_codec: (StateCodec[S] | None)
  let _position: USize

  new val create(
    path: _Path[A],
    key': KeyExtractor[A],
    computation': StateComputation[A, B, S],
    max_keys: USize,
    state_codec': (StateCodec[S] | None) = None)
  =>
    _path = path
    _key = key'
    _computation = computation'
    _max = max_keys
    _state_codec = state_codec'
    _position = path.position() + 1

  fun address(): String => _path.address()
  fun service(): U16 => _path.service()
  fun framing(): _Framing ? => _path.framing()?
  fun source_desc(): _SourceDesc ? => _path.source_desc()?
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
    let stage = _Computed(_computation.name(), _max)
    if not (coverage.add[A](_position, _Selected) and
      coverage.add[B](_position, stage))
    then
      _StageLabel(_position, stage.name) + "missing codec"
    end

  fun checkpoint(stages: Array[_CheckpointStage]): (String | None) =>
    match _path.checkpoint(stages)
    | let reason: String => return reason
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
    stages.push(_KeyedStage(_position, stage_name, _max, schema))
    None

  fun val bind(
    dest: _Step[B],
    cut: (_Cut | None) = None,
    slots: (Array[_StateSlot] | None) = None)
    : _Head
  =>
    let keyed = _Keyed[A, B, S](this, dest, cut, slots isnt None)
    let head = _path.bind(keyed, cut, slots)
    match slots
    | let list: Array[_StateSlot] => list.push(keyed)
    end
    head

  fun val before(cut: _Cut): _Head ? =>
    if cut.edge.position != _position then return _path.before(cut)? end
    match cut.edge.kind
    | _Selected => _path.bind(_Pack[A](cut.edge, _key)?, cut)
    | let stage: _Computed => bind(_Pack[B](cut.edge)?, cut)
    else error
    end

  fun val after(cut: _Cut, dest: _Step[B]): _Inbound ? =>
    if (cut.edge.position == _position) and cut.edge.computed() then
      return _Unpack[B](cut, dest)?
    end
    let keyed = _Keyed[A, B, S](this, dest, cut)
    if cut.edge.position != _position then return _path.after(cut, keyed)? end
    if cut.edge.kind isnt _Selected then error end
    _Unpack[A].selected(cut, keyed)?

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
  fun position(): USize => _position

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
    slots: (Array[_StateSlot] | None) = None)
    : _Head
  =>
    _path.bind(_Expand[A, B](this, dest, cut), cut, slots)

  fun val before(cut: _Cut): _Head ? =>
    if cut.edge.position != _position then return _path.before(cut)? end
    if not cut.edge.computed() then error end
    bind(_Pack[B](cut.edge)?, cut)

  fun val after(cut: _Cut, dest: _Step[B]): _Inbound ? =>
    if cut.edge.position != _position then
      return _path.after(cut, _Expand[A, B](this, dest, cut))?
    end
    if not cut.edge.computed() then error end
    _Unpack[B](cut, dest)?

  fun limit(): USize => _max
  fun computation(): StatelessComputation[A, B] => _computation

primitive _StageLabel
  fun apply(position: USize, name: String): String =>
    "stage " + position.string() + " / " + name + " / "
