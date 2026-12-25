use net = "net"
use time = "time"

actor _Run is net.TCPListenerActor
  let _env: Env
  let _label: String
  let _config: _Endpoints
  var _driver: (_Driver iso | None)
  let _timers: time.Timers = time.Timers
  var _sink: (_Sink | _Connect | None)
  var _socket: net.TCPListener = net.TCPListener.none()
  var _source: (_Source | _ReplaySource | None) = None
  var _session: (_ReplaySession iso | None) = None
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
    _timers(time.Timer(_Startup(this), time.Nanos.from_seconds(30)))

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
    _timers(time.Timer(_Startup(this), time.Nanos.from_seconds(30)))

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
      _timers(time.Timer(_Startup(this), time.Nanos.from_seconds(30)))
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
          _timers(time.Timer(_Startup(this), time.Nanos.from_seconds(30)))
        end
      | let err: String =>
        _fail(err)
      end
    else
      _Unreachable()
      _fail("checkpoint / read / missing session")
    end

  be connected() =>
    if not _life.connected() then return end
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
    let sink: _Writer =
      match \exhaustive\ _sink
      | let local: _Sink => local
      | let peer: _Connect => peer
      | None => error
      end
    let auth = net.TCPServerAuth(net.TCPListenAuth(_env.root))
    match _driver = None
    | let value: _Driver iso =>
      let source = _Source(this, auth, fd, consume value, sink, _config.framing)
      _source = source
      dispose()
      return source
    end
    match _session = None
    | let session: _ReplaySession iso =>
      let source = _ReplaySource(this, auth, fd, consume session, sink)
      _source = source
      dispose()
      return source
    end
    error

  be ready() =>
    if not _life.starting() then return end
    match \exhaustive\ _sink
    | let peer: _Connect => peer.input_ready()
    | let local: _Sink => _ready()
    | None => _Unreachable()
    end

  be started() => _ready()

  fun ref _ready() =>
    if not _life.started() then return end
    _timers.dispose()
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
    | let peer: _Connect => peer.drain(count)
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

  be startup_failed(reason: String) =>
    if _life.setup() then _fail(reason) end

  be failed(reason: String) => _fail(reason)

  fun ref _fail(reason: String) =>
    let listening = _life.listening()
    if not _life.fail() then return end
    _timers.dispose()
    if listening then _socket.close() end
    match _session = None
    | let session: _ReplaySession iso => session.dispose()
    end
    match \exhaustive\ _source
    | let source: _Source => source.dispose()
    | let source: _ReplaySource => source.dispose()
    | None => None
    end
    match \exhaustive\ _sink
    | let local: _Sink => local.dispose()
    | let peer: _Connect => peer.dispose()
    | None => None
    end
    _env.err.print(_label + " / " + reason)
    _env.exitcode(1)

class iso _Startup is time.TimerNotify
  let _run: _StartTimeout

  new iso create(run: _StartTimeout) => _run = run

  fun ref apply(timer: time.Timer, count: U64): Bool =>
    _run.startup_failed("setup / deadline exceeded")
    false

  fun ref cancel(timer: time.Timer) =>
    _run.startup_failed("setup / timer failed")
