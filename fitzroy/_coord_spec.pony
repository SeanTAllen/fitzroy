use buffered = "buffered"
use m = "msgpack"

primitive _CoordConnectorRole
primitive _CoordListenerRole

type _CoordRole is (_CoordConnectorRole | _CoordListenerRole)

primitive _CoordRoleByte
  fun apply(role: _CoordRole): U8 =>
    match \exhaustive\ role
    | _CoordConnectorRole => 1
    | _CoordListenerRole => 2
    end

  fun from_u8(raw: U8): (_CoordRole | None) =>
    match raw
    | 1 => _CoordConnectorRole
    | 2 => _CoordListenerRole
    else None
    end

primitive _CutPartition
  fun is_connector(stage_pos: USize, cut_edge: _Edge): Bool =>
    // _Encoded is registered at position 0, after all pipeline stages.
    if cut_edge.kind is _Encoded then return true end
    if (cut_edge.kind is _Body) or (cut_edge.kind is _Decoded) then
      return false
    end
    (stage_pos < cut_edge.position) or
      ((stage_pos == cut_edge.position) and cut_edge.computed())

  fun limits(
    stages: Array[_CheckpointStage] val,
    role: _CoordRole,
    cut_edge: _Edge)
    : Array[USize] val
  =>
    let want_connector = role is _CoordConnectorRole
    let built = recover trn Array[USize] end
    for stage in stages.values() do
      match \exhaustive\ stage
      | let keyed: _KeyedStage =>
        if _CutPartition.is_connector(keyed.position, cut_edge) ==
          want_connector
        then
          built.push(keyed.limit)
        end
      | let _: (_PaneStage | _GroupStage | _EphemeralStage) => _Unreachable()
      | let _: _StatelessStage => None
      end
    end
    consume built

primitive _CoordinatedDescribe
  // Omit endpoints, every_frames, and transfer codecs so on-disk
  // checkpoints stay portable across restarts.
  fun apply(
    name: String,
    revision: String,
    source: String,
    desc: _ReplaySourceDesc,
    role: _CoordRole,
    cut_index: USize,
    stages: Array[_CheckpointStage] box)
    : String ?
  =>
    if (revision.size() == 0) or (desc.stream_id.size() == 0) then error end
    let out: buffered.Writer = buffered.Writer
    m.MessagePackEncoder.array(out, 9)
    m.MessagePackEncoder.uint(out, 2) // Coordinated checkpoint desc version.
    _Describe._bin(out, name)?
    _Describe._bin(out, revision)?
    _Describe._bin(out, source)?
    m.MessagePackEncoder.array(out, 3)
    m.MessagePackEncoder.uint(out, 2)
    m.MessagePackEncoder.uint(out, _ReplayWire.version())
    _Describe._bin(out, desc.stream_id)?
    m.MessagePackEncoder.uint(out, 1) // Placement policy version.
    m.MessagePackEncoder.uint(out, cut_index.u64())
    m.MessagePackEncoder.uint(out, _CoordRoleByte(role).u64())
    _CheckpointDescribe._encode_stages(out, stages)?
    if out.size() > _Limits.description() then error end
    _Describe._finish(out)

  fun wire(
    name: String,
    revision: String,
    source: String,
    desc: _ReplaySourceDesc,
    every_frames: U64,
    cut_index: USize,
    config: _Endpoints,
    edges: Array[_Edge] val,
    stages: Array[_CheckpointStage] box)
    : String ?
  =>
    if (revision.size() == 0) or (desc.stream_id.size() == 0) or
      (every_frames == 0)
    then
      error
    end
    let out: buffered.Writer = buffered.Writer
    m.MessagePackEncoder.array(out, 14)
    m.MessagePackEncoder.uint(out, _Wire.version_v2())
    _Describe._bin(out, name)?
    _Describe._bin(out, revision)?
    _Describe._bin(out, source)?
    _Describe._bin(out, config.host)?
    m.MessagePackEncoder.uint(out, config.port.u64())
    _Describe._bin(out, config.destination)?
    m.MessagePackEncoder.uint(out, config.service.u64())
    m.MessagePackEncoder.array(out, 3)
    m.MessagePackEncoder.uint(out, 2)
    m.MessagePackEncoder.uint(out, _ReplayWire.version())
    _Describe._bin(out, desc.stream_id)?
    m.MessagePackEncoder.uint(out, every_frames)
    m.MessagePackEncoder.uint(out, 1) // Placement policy version.
    m.MessagePackEncoder.uint(out, cut_index.u64())
    if edges.size() > _Limits.description() then error end
    m.MessagePackEncoder.array(out, edges.size().u32())
    for edge in edges.values() do
      _Describe._edge(out, edge)?
    end
    _CheckpointDescribe._encode_stages(out, stages)?
    if out.size() > _Limits.description() then error end
    _Describe._finish(out)

  fun build_spec(
    name: String,
    revision: String,
    source: String,
    desc: _ReplaySourceDesc,
    role: _CoordRole,
    cut_index: USize,
    routes: _Routes,
    stages: Array[_CheckpointStage] val)
    : (_CoordinatedSpec | String)
  =>
    let description =
      try apply(name, revision, source, desc, role, cut_index, stages)?
      else return "checkpoint description too large"
      end
    let spec_digest =
      try _DigestBytes.sha256(description)?
      else return "checkpoint description digest failed"
      end
    try
      _CoordinatedSpec._create(
        description,
        spec_digest,
        desc.stream_id,
        role,
        cut_index,
        routes,
        stages)?
    else "invalid cut index"
    end

class val _CoordinatedSpec
  let description: String
  let spec_digest: _Bytes
  let limits: Array[USize] val
  let stream_id: String
  let role: _CoordRole
  let cut_index: USize
  let routes: _Routes
  let one_per_frame: Bool

  new val _create(
    description': String,
    spec_digest': _Bytes,
    stream_id': String,
    role': _CoordRole,
    cut_index': USize,
    routes': _Routes,
    stages: Array[_CheckpointStage] val)
    ?
  =>
    let cut_edge = routes'.edges(cut_index')?
    description = description'
    spec_digest = spec_digest'
    limits = _CutPartition.limits(stages, role', cut_edge)
    stream_id = stream_id'
    role = role'
    cut_index = cut_index'
    routes = routes'
    one_per_frame = routes'.one_per_frame(cut_index')

  fun val bind_fresh(active_epoch: U64): (_Driver iso^ | String) =>
    if active_epoch == 0 then return "checkpoint / invalid epoch" end
    try
      let driver = _bind_restore(active_epoch, 0)?
      driver._seal_restore()
      consume driver
    else
      "checkpoint / cannot bind pipeline"
    end

  fun val _bind_restore(active_epoch: U64, base_frame: U64): _Driver iso^ ? =>
    if active_epoch == 0 then error end
    let spec: _CoordinatedSpec = this
    let r = routes
    let idx = cut_index
    let expected = limits.size()
    match \exhaustive\ role
    | _CoordConnectorRole =>
      recover iso
        let slots = Array[_StateSlot](expected)
        let head = r.before(idx, slots, active_epoch)?
        let binding = _CheckpointBinding.coordinated(spec, slots, active_epoch)
        _Driver(head, base_frame, binding)
      end
    | _CoordListenerRole =>
      recover iso
        let slots = Array[_StateSlot](expected)
        let head = r.receiver(idx, slots, base_frame, active_epoch)?
        let binding = _CheckpointBinding.coordinated(spec, slots, active_epoch)
        _Driver.inbound(head, binding)
      end
    end

class val _CoordinatedJob
  let endpoints: _Endpoints
  let routes: _Routes
  let cut_index: USize
  let every_frames: U64
  let stream_id: String
  let wire_description: String

  new val create(
    name: String,
    revision: String,
    source: String,
    desc: _ReplaySourceDesc,
    every_frames': U64,
    cut_index': USize,
    endpoints': _Endpoints,
    routes': _Routes,
    stages: Array[_CheckpointStage] val)
    ?
  =>
    routes'.edges(cut_index')?
    endpoints = endpoints'
    routes = routes'
    cut_index = cut_index'
    every_frames = every_frames'
    stream_id = desc.stream_id
    wire_description =
      _CoordinatedDescribe.wire(
        name,
        revision,
        source,
        desc,
        every_frames',
        cut_index',
        endpoints',
        routes'.edges,
        stages)?
