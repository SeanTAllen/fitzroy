use net = "net"
use time = "time"

actor _Run is net.TCPListenerActor
  let _env: Env
  let _label: String
  let _config: _Endpoints
  var _driver: (_Driver iso | None)
  embed _startup: _Startup = _Startup(this)
  var _sink: (_Sink | _Connect | _CoordConnect | None)
  var _socket: net.TCPListener = net.TCPListener.none()
  var _source: (_Source | _ReplaySource | None) = None
  var _session: (_ReplaySession iso | _ConnectorSession iso | None) = None
  embed _life: _Lifecycle
  var _records: U64 = 0

  new create(
    env: Env,
    label: String,
    config: _Endpoints,
    driver: _Driver iso)
  =>
    _env = env
    _label = label
    _config = config
    _driver = consume driver
    _life = _Lifecycle(_Connecting)
    _sink = _Sink(this, net.TCPConnectAuth(env.root), config)
    _startup.start()

  new connect(
    env: Env,
    label: String,
    job: _Job,
    port: U16,
    driver: _Driver iso)
  =>
    _env = env
    _label = label
    _config = job.endpoints
    _driver = consume driver
    _life = _Lifecycle(_Connecting)
    _sink = _Connect(this, net.TCPConnectAuth(env.root), job, port)
    _startup.start()

  new coordinated(
    env: Env,
    label: String,
    job: _CoordinatedJob,
    port: U16,
    session: _ConnectorSession iso)
  =>
    _env = env
    _label = label
    _config = job.endpoints
    _driver = None
    _life = _Lifecycle(_Connecting)
    _sink =
      _CoordConnect(
        this,
        net.TCPConnectAuth(env.root),
        job,
        port,
        consume session)
    _startup.start()

  new recoverable(
    env: Env,
    label: String,
    config: _Endpoints,
    session: _ReplaySession iso)
  =>
    _env = env
    _label = label
    _config = config
    _driver = None
    if session.needs_restore() then
      _life = _Lifecycle(_Restoring)
      _sink = None
      _session = consume session
      _step_restore()
    else
      _life = _Lifecycle(_Connecting)
      _session = consume session
      _sink = _Sink(this, net.TCPConnectAuth(env.root), config)
      _startup.start()
    end

  be _step_restore() =>
    if not _life.restoring() then return end
    match _session = None
    | let s: _ReplaySession iso =>
      match \exhaustive\ s.step_restore()
      | _StepProgress =>
        _session = consume s
        _step_restore()
      | let _: U64 =>
        _session = consume s
        if _life.restored() then
          _sink = _Sink(this, net.TCPConnectAuth(_env.root), _config)
          _startup.start()
        end
      | let err: String =>
        _fail(err)
      end
    else
      _Unreachable()
      _fail("checkpoint / read / missing session")
    end

  be connected() =>
    if _life.connected() then _listen() end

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
    else
      _fail("setup / cannot read listener address")
    end

  fun ref _on_listen_failure() => _fail("setup / listen failed")

  fun ref _on_closed() =>
    if _life.listening() then _fail("setup / listener closed") end

  fun ref _on_accept(fd: U32): (_Source | _ReplaySource) ? =>
    if not _life.accept() then error end
    let auth = net.TCPServerAuth(net.TCPListenAuth(_env.root))
    let source =
      match (_driver = None, _session = None, _sink)
      | (let d: _Driver iso, None, let writer: (_Sink | _Connect)) =>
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
    match \exhaustive\ _sink
    | let peer: (_Connect | _CoordConnect) => peer.input_ready()
    | let local: _Sink => _ready()
    | None => _Unreachable()
    end

  be started() => _ready()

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
    | let local: _Sink => local.drain(count)
    | let peer: (_Connect | _CoordConnect) => peer.drain(count)
    | None => _Unreachable()
    end

  be drained() =>
    match \exhaustive\ _source
    | let source: _ReplaySource =>
      if _life.releasing() then source.release_store() end
    | let _: _Source =>
      if not _life.drained() then return end
      _env.out.print("records " + _records.string())
    | None => _Unreachable()
    end

  be store_released() =>
    if not _life.released() then return end
    _env.out.print("records " + _records.string())

  be suspend_startup() =>
    if _life.setup() then _startup.suspend() end

  be expired(timer: time.Timer tag, fired: Bool) =>
    match _startup.expired(timer, fired)
    | let reason: String => _fail(reason)
    end

  be failed(reason: String) => _fail(reason)

  fun ref _fail(reason: String) =>
    let listening = _life.listening()
    if not _life.fail() then return end
    _startup.dispose()
    if listening then _socket.close() end
    match _session = None
    | let session: (_ReplaySession iso | _ConnectorSession iso) =>
      session.dispose()
    end
    match \exhaustive\ _source
    | let source: _Source => source.dispose()
    | let source: _ReplaySource => source.dispose()
    | None => None
    end
    match \exhaustive\ _sink
    | let local: _Sink => local.dispose()
    | let peer: (_Connect | _CoordConnect) => peer.dispose()
    | None => None
    end
    _env.err.print(_label + " / " + reason)
    _env.exitcode(1)
