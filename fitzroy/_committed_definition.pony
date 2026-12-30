type _PairSetup is (_CommittedCoordSpec, ((U16, _Partitions) | None))

interface val _CommittedDefinition
  fun source(): String
  fun partitions(): _Partitions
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

  fun val identity(
    name: String,
    revision: String,
    role: _CoordRole,
    codecs: _Registrations,
    cut: (USize | None))
    : (_PairIdentity | String)

  fun val coordinated(
    name: String,
    revision: String,
    role: _CoordRole,
    every_frames: U64,
    receiver_port: U16,
    codecs: _Registrations,
    cut: (USize | None),
    status: (U16 | None))
    : (_PairSetup | String)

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
  fun partitions(): _Partitions => _Partitions.local(_input)

  fun endpoints(receiver_port: U16): (_Endpoints | String) =>
    match _endpoint_error(receiver_port)
    | let reason: String => reason
    else _endpoints(receiver_port)
    end

  fun _endpoint_error(receiver_port: (U16 | None)): (String | None) =>
    if not _Address(_input.address()) then
      return "expected numeric source IP address"
    end
    match receiver_port
    | U16(0) => "receiver port must be nonzero"
    end

  fun _endpoints(receiver_port: U16): _Endpoints =>
    _Endpoints(
      _name,
      _input.address(),
      _input.service(),
      None,
      "127.0.0.1",
      receiver_port)

  fun val spec(name: String, revision: String): (_CommittedSpec | String) =>
    let id =
      match \exhaustive\ _receiver()
      | let valid: _Bytes => valid
      | let problem: String => return problem
      end
    let replay =
      match \exhaustive\
        _DeclareCheckpoint[A](name, revision, _name, _input, this)
      | let spec': _CheckpointSpec => spec'
      | let reason: String => return reason
      end
    let schema = _codec.schema()
    match _schema_error(schema)
    | let problem: String => return problem
    end
    try _CommittedSpec(replay, id, schema)?
    else "cannot construct committed output description"
    end

  fun _schema_error(schema: String): (String | None) =>
    if schema.size() == 0 then "empty output codec schema" end

  fun _receiver(): (_Bytes | String) =>
    try _ParseId(_id)?
    else "invalid receiver ID"
    end

  fun val coordinated(
    name: String,
    revision: String,
    role: _CoordRole,
    every_frames: U64,
    receiver_port: U16,
    codecs: _Registrations,
    cut: (USize | None),
    status: (U16 | None))
    : (_PairSetup | String)
  =>
    if every_frames == 0 then return "checkpoint interval must be positive" end
    match \exhaustive\
      _declare(name, revision, role, codecs, cut, receiver_port)
    | let d: _PairDeclaration =>
      try
        let job =
          _CommittedCoordSpec._create(
            d, every_frames, _endpoints(receiver_port))?
        match status
        | let port: U16 =>
          let connector = role is _CoordConnectorRole
          (job, (port, _Partitions.pair(d.routes.edges, connector, d.index)))
        else (job, None)
        end
      else "cannot construct coordinated committed output description"
      end
    | let reason: String => reason
    end

  fun val identity(
    name: String,
    revision: String,
    role: _CoordRole,
    codecs: _Registrations,
    cut: (USize | None))
    : (_PairIdentity | String)
  =>
    match \exhaustive\ _declare(name, revision, role, codecs, cut, None)
    | let d: _PairDeclaration => d.identity
    | let reason: String => reason
    end

  fun val _declare(
    name: String,
    revision: String,
    role: _CoordRole,
    codecs: _Registrations,
    cut: (USize | None),
    receiver_port: (U16 | None))
    : (_PairDeclaration | String)
  =>
    let id =
      match \exhaustive\ _receiver()
      | let valid: _Bytes => valid
      | let problem: String => return problem
      end
    let schema = _codec.schema()
    match _schema_error(schema)
    | let problem: String => return problem
    end
    match _endpoint_error(receiver_port)
    | let problem: String => return problem
    end
    (let source_name, let desc, let stages) =
      match \exhaustive\
        _DeclareCheckpoint.coordinated[A](revision, _name, _input)
      | (let src: String, let d: _ReplaySourceDesc,
        let st: Array[_CheckpointStage] val)
      =>
        (src, d, st)
      | let reason: String => return reason
      end
    let resolved =
      match \exhaustive\ routes(codecs)
      | let found: _CommittedRoutes => found
      | let reason: String => return reason
      end
    let index =
      match \exhaustive\ cut
      | let i: USize => i
      | None => resolved.preferred()
      end
    if index >= resolved.edges.size() then return "invalid cut index" end
    try
      _PairDeclaration._create(
        name,
        revision,
        source_name,
        desc,
        stages,
        role,
        id,
        schema,
        resolved,
        index)?
    else
      "cannot construct coordinated committed output description"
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
