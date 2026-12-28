interface val _CommittedDefinition
  fun source(): String
  fun val routes(codecs: _Registrations): (_CommittedRoutes | String)
  fun val before(cut: _Cut, slots: Array[_StateSlot], epoch: U64): _Head ?

  fun val after(
    cut: _Cut,
    slots: Array[_StateSlot],
    base_frame: U64,
    epoch: U64)
    : _Inbound ?

  fun endpoints(receiver_port: U16): (_Endpoints | String)
  fun val spec(name: String, revision: String): (_CommittedSpec | String)

class val _CommittedTerminal[A: Any val] is
  (_CommittedDefinition & _CheckpointBinder)
  let _name: String
  let _input: _Path[A]
  let _codec: Codec[A]
  let _id: String

  new val create(
    name: String,
    input: _Path[A],
    codec: Codec[A],
    receiver_id: String)
  =>
    _name = name
    _input = input
    _codec = codec
    _id = receiver_id

  fun source(): String => _name

  fun endpoints(receiver_port: U16): (_Endpoints | String) =>
    if not _Address(_input.address()) then
      return "expected numeric source IP address"
    end
    if receiver_port == 0 then return "receiver port must be nonzero" end
    _Endpoints(
      _name,
      _input.address(),
      _input.service(),
      None,
      "127.0.0.1",
      receiver_port)

  fun val spec(name: String, revision: String): (_CommittedSpec | String) =>
    let id =
      try _ParseId(_id)?
      else return "invalid receiver ID"
      end
    let replay =
      match \exhaustive\
        _DeclareCheckpoint[A](name, revision, _name, _input, this)
      | let spec': _CheckpointSpec => spec'
      | let reason: String => return reason
      end
    let schema = _codec.schema()
    if schema.size() == 0 then return "empty output codec schema" end
    try _CommittedSpec(replay, id, schema)?
    else "cannot construct committed output description"
    end

  fun val bind_checkpoint(slots: Array[_StateSlot]): _Head =>
    _input.bind(_CommittedWrite[A](_codec) where slots = slots)

  fun val routes(codecs: _Registrations): (_CommittedRoutes | String) =>
    let path = _input
    match \exhaustive\ recover val _RouteEdges[A](path, codecs) end
    | let edges: Array[_Edge] val => _CommittedRoutes(this, edges)
    | let reason: String => reason
    end

  fun val before(cut: _Cut, slots: Array[_StateSlot], epoch: U64): _Head ? =>
    if cut.edge.kind is _Encoded then
      _input.bind(_PackCommitted[A](_codec, epoch)?, cut, slots)
    else
      _input.before(cut, slots, epoch)?
    end

  fun val after(
    cut: _Cut,
    slots: Array[_StateSlot],
    base_frame: U64,
    epoch: U64)
    : _Inbound ?
  =>
    if cut.edge.kind is _Encoded then
      _Unpack[_Bytes](cut, _OutputBytes, base_frame, epoch)?
    else
      _input.after(cut, _CommittedWrite[A](_codec), slots, base_frame, epoch)?
    end
