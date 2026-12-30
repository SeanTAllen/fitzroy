use files = "files"
use net = "net"
use time = "time"

// Startup can fail while the source's terminal report is already queued.
// Retiring the listener must not discard that report or its close error.
class _CommittedLaunch
  var _pending: (None | String | _LedgerClosed) = None

  fun ref stop(reason: String): Bool =>
    if _pending isnt None then return false end
    _pending = reason
    true

  fun ref settle(report: _ReplayResult): (_ReplayResult | None) =>
    match _pending = _LedgerClosed
    | _LedgerClosed => None
    | let first: String => _ReplayResult(first, report.failure)
    else report
    end

// Delay the store reservation until the status listener binds.
class _StartCommitted
  let path: files.FilePath
  let spec: _CommittedSpec
  let lineage: _Bytes
  let every: U64
  var ops: (_LedgerOps iso | None)

  new create(
    path': files.FilePath,
    spec': _CommittedSpec,
    lineage': _Bytes,
    every': U64,
    ops': (_LedgerOps iso | None))
  =>
    path = path'
    spec = spec'
    lineage = lineage'
    every = every'
    ops = consume ops'

actor _Run is net.TCPListenerActor
  let _env: Env
  let _label: String
  let _config: _Endpoints
  var _input: (_PlainInput iso | None)
  embed _startup: _Startup = _Startup(this)
  var _sink: (_LocalSink | _Connect | _CoordConnect | _CommittedLaunch | None)
  var _socket: net.TCPListener = net.TCPListener.none()
  var _source: (_Source | _ReplaySource | None) = None
  var _session: (_ReplaySession iso | _ConnectorSession iso | None) = None
  embed _life: _Lifecycle
  var _records: U64 = 0
  var _merge: (_MergeStart | None) = None
  var _status: (_StatusListener | None) = None
  var _pending: (((_PlainJob | _CoordinatedJob), U16) | _StartCommitted | None)
    = None

  new create(
    env: Env,
    label: String,
    config: _Endpoints,
    input: _PlainInput iso,
    status: ((U16, _Partitions) | None) = None)
  =>
    _env = env
    _label = label
    _config = config
    _input = consume input
    _life = _Lifecycle(_Connecting)
    _sink = None
    _start_local(status)

  fun ref _start_local(status: ((U16, _Partitions) | None)) =>
    match status
    | (let port: U16, let parts: _Partitions) =>
      _status = _StatusListener(_env.root, this, port, parts)
    else _open_local()
    end

  fun ref _open_local() =>
    _sink = _OpenOutputs(this, net.TCPConnectAuth(_env.root), _config)
    _startup.start()

  new connect(
    env: Env,
    label: String,
    job: _PlainJob,
    port: U16,
    input: _PlainInput iso,
    status: (U16 | None) = None)
  =>
    _env = env
    _label = label
    _config =
      match \exhaustive\ job
      | let single: _Job => single.endpoints
      | let pair: _MergeJob =>
        _merge = _MergeStart
        pair.endpoints
      end
    _input = consume input
    _life = _Lifecycle(_Connecting)
    _sink = None
    match status
    | let requested: U16 =>
      _pending = (job, port)
      let parts =
        match \exhaustive\ job
        | let plain: _Job =>
          _Partitions.pair(plain.routes.edges, true, plain.routes.preferred())
        | let pair: _MergeJob => pair.launch.partitions(_LeftInput)
        end
      _status = _StatusListener(env.root, this, requested, parts)
    else _connect_peer(job, port)
    end

  fun ref _connect_peer(job: _PlainJob, port: U16) =>
    _sink = _Connect(this, net.TCPConnectAuth(_env.root), job, port)
    _startup.start()

  be status_lost() =>
    _env.err.print(_label + " / status / listener closed")

  be status_bound(port: U16) =>
    if (_status is None) or (_sink isnt None) then return end
    let available =
      match _pending
      | (let pair: _MergeJob, let service: U16) =>
        _StatusPort.merged(port, _config, pair.right, service)
      | (_, let service: U16) => _StatusPort.available(port, _config, service)
      else _StatusPort.available(port, _config, 0)
      end
    if not available then
      _fail("status / port conflict")
      return
    end
    _env.out.print("status 127.0.0.1 " + port.string())
    _env.out.flush()
    match \exhaustive\ _pending = None
    | (let job: _PlainJob, let service: U16) => _connect_peer(job, service)
    | (let job: _CoordinatedJob, let service: U16) =>
      match _session = None
      | let session: _ConnectorSession iso =>
        _connect_coordinated(job, service, consume session)
      else _Unreachable()
      end
    | let start: _StartCommitted =>
      _open_committed(
        start.path, start.spec, start.lineage, start.every, start.ops = None)
    | None => _open_local()
    end

  be entity_count_query(client: _StatusClient) =>
    if _life.status() is _Finished then
      client.dispose()
      return
    end
    match \exhaustive\ _source
    | let worker: _Source => worker.entity_count_query(client)
    | let replay: _ReplaySource => replay.entity_count_query(client)
    | None =>
      match \exhaustive\ _session = None
      | let local: _ReplaySession iso =>
        client.entities(local.key_counts())
        _session = consume local
      | let peer: _ConnectorSession iso =>
        client.entities(peer.key_counts())
        _session = consume peer
      | None =>
        match _sink
        | let _: _CoordConnect => client.dispose()
        else client.entities(None)
        end
      end
    end

  be source_ids_query(client: _StatusClient) =>
    if _life.status() is _Finished then
      client.dispose()
    elseif _life.source_bound() then
      client.sources((_config.source, _config_is_pair()))
    else
      client.sources(None)
    end

  be status_query(client: _StatusClient) =>
    client.reply(_life.status(), _config_is_pair())

  fun _config_is_pair(): Bool =>
    match _sink
    | let _: (_Connect | _CoordConnect) => true
    else false
    end

  fun ref _stop_status() =>
    match _status = None
    | let listener: _StatusListener => listener.stop()
    end

  new coordinated(
    env: Env,
    label: String,
    job: _CoordinatedJob,
    port: U16,
    session: _ConnectorSession iso,
    status: (U16 | None) = None)
  =>
    _env = env
    _label = label
    _config = job.endpoints
    _input = None
    _life = _Lifecycle(_Connecting)
    _sink = None
    match status
    | let requested: U16 =>
      _session = consume session
      _pending = (job, port)
      let parts = _Partitions.pair(job.routes.edges, true, job.cut_index)
      _status = _StatusListener(env.root, this, requested, parts)
    else _connect_coordinated(job, port, consume session)
    end

  fun ref _connect_coordinated(
    job: _CoordinatedJob,
    port: U16,
    session: _ConnectorSession iso)
  =>
    _sink =
      _CoordConnect(
        this, net.TCPConnectAuth(_env.root), job, port, consume session)
    _startup.start()

  new recoverable(
    env: Env,
    label: String,
    config: _Endpoints,
    session: _ReplaySession iso,
    status: ((U16, _Partitions) | None) = None)
  =>
    _env = env
    _label = label
    _config = config
    _input = None
    let restoring = session.needs_restore()
    _life = _Lifecycle(if restoring then _Restoring else _Connecting end)
    _sink = None
    _session = consume session
    if restoring then _step_restore(status) else _start_local(status) end

  new committed(
    env: Env,
    label: String,
    config: _Endpoints,
    path: files.FilePath,
    spec: _CommittedSpec,
    lineage: _Bytes,
    every: U64,
    ops: (_LedgerOps iso | None) = None,
    status: ((U16, _Partitions) | None) = None)
  =>
    _env = env
    _label = label
    _config = config
    _input = None
    _life = _Lifecycle(_Connecting)
    _sink = None
    match status
    | (let port: U16, let parts: _Partitions) =>
      _pending = _StartCommitted(path, spec, lineage, every, consume ops)
      _status = _StatusListener(env.root, this, port, parts)
    else _open_committed(path, spec, lineage, every, consume ops)
    end

  fun ref _open_committed(
    path: files.FilePath,
    spec: _CommittedSpec,
    lineage: _Bytes,
    every: U64,
    ops: (_LedgerOps iso | None))
  =>
    _sink = _CommittedLaunch
    _source =
      _ReplaySource.committed(
        this,
        net.TCPConnectAuth(_env.root),
        _config.service,
        path,
        spec,
        lineage,
        every,
        consume ops)

  be _step_restore(status: ((U16, _Partitions) | None)) =>
    if not _life.restoring() then return end
    match _session = None
    | let s: _ReplaySession iso =>
      match \exhaustive\ s.step_restore()
      | _StepProgress =>
        _session = consume s
        _step_restore(status)
      | let _: U64 =>
        _session = consume s
        if _life.restored() then _start_local(status) end
      | let err: String =>
        _fail(err)
      end
    else
      _Unreachable()
      _fail("checkpoint / read / missing session")
    end

  be connected() =>
    if not _life.connected() then return end
    match _sink
    | let _: _CommittedLaunch => _startup.start()
    end
    _listen()

  be recovered(session: _ConnectorSession iso) =>
    if not _life.connected() then
      session.dispose()
      return
    end
    _session = consume session
    _startup.start()
    _listen()

  fun ref _listen() =>
    match net.MakeMaxSpawn(1)
    | let limit: net.MaxSpawn =>
      _socket =
        net.TCPListener(
          net.TCPListenAuth(_env.root),
          _config.host,
          _config.port.string(),
          this where limit = limit)
    else
      _Unreachable()
    end

  fun ref _listener(): net.TCPListener => _socket

  fun ref _on_listening() =>
    // A startup failure can arrive before the asynchronous bind completes.
    if not _life.bound() then
      _socket.close()
      return
    end
    try
      // Pony maps wildcard addresses to loopback in local_address().
      (_, let port) = _socket.local_address().name()?
      _env.out.print("listening " + _config.host + " " + port)
      _env.out.flush()
      if _merge isnt None then (_sink as _Connect).input_ready() end
    else
      _fail("setup / cannot read listener address")
    end

  fun ref _on_listen_failure() => _fail("setup / listen failed")

  fun ref _on_closed() =>
    if _life.listening() then _fail("setup / listener closed") end

  fun ref _on_accept(fd: U32): (_Source | _ReplaySource) ? =>
    if not _life.accept() then error end
    let auth = net.TCPServerAuth(net.TCPListenAuth(_env.root))
    match _source
    | let early: _ReplaySource =>
      early.attach(auth, fd)
      dispose()
      return early
    end
    let source =
      match (_input = None, _session = None, _sink)
      | (let d: _PlainInput iso, None, let writer: (_LocalSink | _Connect)) =>
        _Source(this, auth, fd, consume d, writer, _config.framing)
      | (None, let local: _ReplaySession iso, let sink: _Sink) =>
        _ReplaySource(this, auth, fd, consume local, sink)
      | (None, let session: _ConnectorSession iso, let peer: _CoordConnect) =>
        _ReplaySource.coordinated(this, auth, fd, consume session, peer)
      else
        _Unreachable()
        error
      end
    _source = source
    dispose()
    source

  be ready() =>
    if not _life.starting() then return end
    match _merge
    | let gate: _MergeStart =>
      if gate.client() then _ready() end
      return
    end
    match \exhaustive\ _sink
    | let peer: (_Connect | _CoordConnect) => peer.input_ready()
    | let _: (_LocalSink | _CommittedLaunch) => _ready()
    | None => _Unreachable()
    end

  be started() =>
    match _merge
    | let gate: _MergeStart => if gate.bound() then _ready() end
    else _ready()
    end

  fun ref _ready() =>
    if not _life.started() then return end
    _startup.dispose()
    _env.out.print("ready")
    _env.out.flush()
    match \exhaustive\ _source
    | let source: _Source => source.start_reading()
    | let source: _ReplaySource => source.start_reading()
    | None => _Unreachable()
    end

  be end_input(count: U64) =>
    if not _life.drain() then return end
    _records = count
    match \exhaustive\ _sink
    | let _: _CommittedLaunch => None
    | let local: _LocalSink => local.drain(count)
    | let peer: (_Connect | _CoordConnect) => peer.drain(count)
    | None => _Unreachable()
    end

  be settled(result: _ReplayResult) =>
    match _sink
    | let launch: _CommittedLaunch =>
      match launch.settle(result)
      | let report: _ReplayResult =>
        match report.failure
        | let err: String =>
          _retire()
          _report(err)
        else
          if _life.drained() then
            _stop_status()
            _env.out.print("records " + _records.string())
          else
            _retire()
            _report("output / unexpected settlement")
          end
        end
      end
    end

  be drained() =>
    match \exhaustive\ _source
    | let source: _ReplaySource =>
      if _life.releasing() then source.release_store() end
    | let _: _Source =>
      if not _life.drained() then return end
      _stop_status()
      _env.out.print("records " + _records.string())
    | None => _Unreachable()
    end

  be store_released() =>
    if not _life.released() then return end
    _stop_status()
    _env.out.print("records " + _records.string())

  be suspend_startup() =>
    if _life.setup() then _startup.suspend() end

  be expired(timer: time.Timer tag, fired: Bool) =>
    match _startup.expired(timer, fired)
    | let reason: String => _fail(reason)
    end

  be failed(reason: String) => _fail(reason)

  fun ref _retire(): Bool =>
    let listening = _life.listening()
    if not _life.fail() then return false end
    _stop_status()
    _startup.dispose()
    if listening then _socket.close() end
    true

  fun ref _fail(reason: String) =>
    if not _retire() then return end
    match (_sink, _source)
    | (let launch: _CommittedLaunch, let source: _ReplaySource) =>
      if launch.stop(reason) then source.stop(reason) end
      return
    end
    match _session = None
    | let session: (_ReplaySession iso | _ConnectorSession iso) =>
      session.dispose()
    end
    match \exhaustive\ _source
    | let source: _Source => source.abort()
    | let source: _ReplaySource => source.dispose()
    | None => None
    end
    match \exhaustive\ _sink
    | let _: _CommittedLaunch => _Unreachable()
    | let local: _LocalSink => local.dispose()
    | let peer: (_Connect | _CoordConnect) => peer.dispose()
    | None => None
    end
    _report(reason)

  fun _report(reason: String) =>
    _env.err.print(_label + " / " + reason)
    _env.exitcode(1)
