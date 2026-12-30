use net = "net"

interface val _Launch
  fun label(name: String): String

  fun val before(
    cut: _Cut,
    slots: (Array[_StateSlot] | None) = None,
    epoch: (U64 | None) = None)
    : _Head ?

  fun val after(
    cut: _Cut,
    slots: (Array[_StateSlot] | None) = None,
    base_frame: U64 = 0,
    expected_epoch: (U64 | None) = None)
    : _Inbound ?

  fun val apply(env: Env, name: String, status: (U16 | None) = None)
  fun val bind_plain(): _Driver
  fun local_status(port: (U16 | None)): ((U16, _Partitions) | None)
  fun endpoints(): (_Endpoints | String)
  fun edges(codecs: _Registrations): (Array[_Edge] | String)

  fun val checkpoint_spec(name: String, revision: String)
    : (_CheckpointSpec | String)

  fun val coordinated_parts(revision: String)
    : ((String, _ReplaySourceDesc, Array[_CheckpointStage] val) | String)

  fun val bind_checkpoint(slots: Array[_StateSlot]): _Head

// A bare driver could bypass the commit protocol and write to a raw sink.
class _PlainInput
  let driver: _Driver
  var expanding: Bool = false

  new create(launch: _Launch) => driver = launch.bind_plain()

  new merged(job: _MergeJob) ? =>
    driver = job.sender()?
    expanding = job.left_limit > 1

  new connect(job: _Job) ? =>
    driver = job.routes.sender(job.routes.preferred())?

class val _Direct[A: Any val] is _Launch
  let _name: String
  let _input: _Path[A]
  let _output: TCPSinkConfig[A]
  let _rest: Array[TCPSinkConfig[A]] val

  new val create(
    name: String,
    input: _Path[A],
    output: TCPSinkConfig[A],
    rest: Array[TCPSinkConfig[A]] val = [])
  =>
    _rest = rest
    _name = name
    _input = input
    _output = output

  fun val before(
    cut: _Cut,
    slots: (Array[_StateSlot] | None) = None,
    epoch: (U64 | None) = None)
    : _Head ?
  =>
    if cut.edge.kind is _Encoded then
      _input.bind(_PackOutput[A](_output._encode_with(), epoch)?, cut, slots)
    else
      _input.before(cut, slots, epoch)?
    end

  fun val after(
    cut: _Cut,
    slots: (Array[_StateSlot] | None) = None,
    base_frame: U64 = 0,
    expected_epoch: (U64 | None) = None)
    : _Inbound ?
  =>
    if cut.edge.kind is _Encoded then
      _Unpack[_Bytes](cut, _OutputBytes, base_frame, expected_epoch)?
    else
      _input.after(
        cut,
        _Outputs.bind[A](_output, _rest),
        slots,
        base_frame,
        expected_epoch)?
    end

  fun edges(codecs: _Registrations): (Array[_Edge] | String) =>
    _RouteEdges[A](_input, codecs, _rest.size() == 0)

  fun endpoints(): (_Endpoints | String) =>
    if not _Address(_input.address()) then
      return "expected numeric source IP address"
    end
    let extra =
      match \exhaustive\ _Outputs.validate[A](_output, _rest)
      | let reason: String => return reason
      | let sinks: _ExtraSinks => sinks
      end
    try
      _Endpoints(
        _name,
        _input.address(),
        _input.service(),
        _input.framing()?,
        _output._address(),
        _output._service(),
        extra)
    else
      "header size must be 1 to " + _Limits.bytes().string()
    end

  fun label(name: String): String => name + " / " + _name

  fun val checkpoint_spec(name: String, revision: String)
    : (_CheckpointSpec | String)
  =>
    _DeclareCheckpoint[A](name, revision, _name, _input, this)

  fun val coordinated_parts(revision: String)
    : ((String, _ReplaySourceDesc, Array[_CheckpointStage] val) | String)
  =>
    _DeclareCheckpoint.coordinated[A](revision, _name, _input)

  fun val bind_checkpoint(slots: Array[_StateSlot]): _Head =>
    _input.bind(_Write[A](_output._encode_with()) where slots = slots)

  fun local_status(port: (U16 | None)): ((U16, _Partitions) | None) =>
    match port
    | let number: U16 => (number, _Partitions.local(_input))
    end

  fun val bind_plain(): _Driver =>
    _Driver(_input.bind(_Outputs.bind[A](_output, _rest)))

  fun val apply(env: Env, name: String, status: (U16 | None) = None) =>
    let prefix = label(name)
    let error_message =
      match _input.issue()
      | let reason: String => reason
      else
        match \exhaustive\ endpoints()
        | let config: _Endpoints =>
          let input = recover iso _PlainInput(this) end
          _Run(env, prefix, config, consume input, local_status(status))
          return
        | let reason: String => reason
        end
      end
    env.err.print(prefix + " / config / " + error_message)
    env.exitcode(1)

primitive _DeclareCheckpoint
  fun coordinated[A: Any val](revision: String, source: String, input: _Path[A])
    : ((String, _ReplaySourceDesc, Array[_CheckpointStage] val) | String)
  =>
    if revision.size() == 0 then return "empty application revision" end
    match input.issue()
    | let reason: String => return reason
    end
    let desc =
      try
        match \exhaustive\ input.source_desc()?
        | let replay: _ReplaySourceDesc => replay
        | _PlainU32 | let _: _PlainFramed =>
          return "input / coordinated recovery requires replay source"
        end
      else
        return "header size must be 1 to " + _Limits.bytes().string()
      end
    if input.windowed() then return "windows require one worker" end
    match \exhaustive\ stages[A](input)
    | let list: Array[_CheckpointStage] val => (source, desc, list)
    | let reason: String => reason
    end

  fun stages[A: Any val](input: _Path[A])
    : (Array[_CheckpointStage] val | String)
  =>
    recover val
      let s = Array[_CheckpointStage]
      match input.checkpoint(s)
      | let reason: String => reason
      else s
      end
    end

  fun apply[A: Any val](
    name: String,
    revision: String,
    source: String,
    input: _Path[A],
    binder: _CheckpointBinder)
    : (_CheckpointSpec | String)
  =>
    if revision.size() == 0 then return "empty application revision" end
    match input.issue()
    | let reason: String => return reason
    end
    let desc =
      try input.source_desc()?
      else return "header size must be 1 to " + _Limits.bytes().string()
      end
    let all_stages =
      match \exhaustive\ stages[A](input)
      | let list: Array[_CheckpointStage] val => list
      | let reason: String => return reason
      end
    try _CheckpointSpec(name, revision, source, desc, all_stages, binder)?
    else "checkpoint description too large"
    end

class val _Endpoints
  let source: String
  let host: String
  let port: U16
  let framing: _Framing
  let destination: String
  let service: U16
  let extra: _ExtraSinks

  new val create(
    source': String,
    host': String,
    port': U16,
    framing': _Framing,
    destination': String,
    service': U16,
    extra': _ExtraSinks = [])
  =>
    source = source'
    host = host'
    port = port'
    framing = framing'
    destination = destination'
    service = service'
    extra = extra'

  fun with_sinks(sinks: _ExtraSinks): _Endpoints =>
    _Endpoints(source, host, port, framing, destination, service, sinks)

primitive _Address
  fun apply(host: String): Bool =>
    (not host.contains("\x00")) and
      (net.DNS.is_ip4(host) or net.DNS.is_ip6(host))

primitive _ReplayLaunch
  fun prepare(
    name: String,
    launch: _Launch,
    checkpoint: CheckpointConfig,
    max_entries: USize = 64,
    max_bytes: USize = 262_144,
    ops: (_StoreOps iso | None) = None)
    : ((_Endpoints, _ReplaySession iso^) | String)
  =>
    let spec =
      match \exhaustive\ launch.checkpoint_spec(name, checkpoint._revision())
      | let built: _CheckpointSpec => built
      | let reason: String => return "config / " + reason
      end
    let config =
      match \exhaustive\ launch.endpoints()
      | let resolved: _Endpoints => resolved
      | let reason: String => return "config / " + reason
      end
    match \exhaustive\
      _OpenReplaySession(
        checkpoint._directory(),
        spec,
        checkpoint._every_frames(),
        max_entries,
        max_bytes,
        consume ops)
    | let session: _ReplaySession iso => (config, consume session)
    | let reason: String => reason
    end

  fun start(
    env: Env,
    name: String,
    launch: _Launch,
    checkpoint: CheckpointConfig,
    status: (U16 | None) = None)
  =>
    let prefix = launch.label(name)
    match \exhaustive\ prepare(name, launch, checkpoint)
    | (let config: _Endpoints, let session: _ReplaySession iso) =>
      _Run.recoverable(
        env, prefix, config, consume session, launch.local_status(status))
    | let reason: String =>
      env.err.print(prefix + " / " + reason)
      env.exitcode(1)
    end
