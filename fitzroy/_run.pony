use net = "net"
use time = "time"

primitive _Connecting
primitive _Binding
primitive _Listening
primitive _Starting
primitive _Running
primitive _Draining
primitive _Finished

actor _Run[A: Any val] is net.TCPListenerActor
  let _env: Env
  let _label: String
  let _input: TCPSourceConfig[A]
  let _output: TCPSinkConfig[A]
  let _framing: _Framing
  let _timers: time.Timers = time.Timers
  let _sink: _Sink[A]
  var _socket: net.TCPListener = net.TCPListener.none()
  var _source: (_Source[A] | None) = None
  var _phase:
    ( _Connecting | _Binding | _Listening | _Starting | _Running | _Draining
      | _Finished ) = _Connecting
  var _records: U64 = 0

  new create(
    env: Env,
    label: String,
    input: TCPSourceConfig[A],
    output: TCPSinkConfig[A],
    framing: _Framing)
  =>
    _env = env
    _label = label
    _input = input
    _output = output
    _framing = framing
    _sink = _Sink[A](this, net.TCPConnectAuth(env.root), output)
    _timers(time.Timer(_Startup[A](this), time.Nanos.from_seconds(30)))

  be connected() =>
    if _phase isnt _Connecting then return end
    _phase = _Binding
    match net.MakeMaxSpawn(1)
    | let limit: net.MaxSpawn =>
      _socket =
        net.TCPListener(
          net.TCPListenAuth(_env.root),
          _input._address(),
          _input._service().string(),
          this where limit = limit)
    else
      _Unreachable()
    end

  fun ref _listener(): net.TCPListener => _socket

  fun ref _on_listening() =>
    // A startup failure can arrive before the asynchronous bind completes.
    if _phase isnt _Binding then
      _socket.close()
      return
    end
    _phase = _Listening
    try
      // Pony maps wildcard addresses to loopback in local_address().
      (_, let port) = _socket.local_address().name()?
      _env.out.print("listening " + _input._address() + " " + port)
      _env.out.flush()
    else
      _fail("setup / cannot read listener address")
    end

  fun ref _on_listen_failure() => _fail("setup / listen failed")

  fun ref _on_closed() =>
    if _phase is _Listening then _fail("setup / listener closed") end

  fun ref _on_accept(fd: U32): _Source[A] ? =>
    if _phase isnt _Listening then error end
    _phase = _Starting
    let auth = net.TCPServerAuth(net.TCPListenAuth(_env.root))
    let source =
      _Source[A](
        this,
        auth,
        fd,
        _input._decode_with(),
        _output._encode_with(),
        _sink,
        _framing)
    _source = source
    dispose()
    source

  be ready() =>
    if _phase isnt _Starting then return end
    _phase = _Running
    _timers.dispose()
    _env.out.print("ready")
    _env.out.flush()
    match _source
    | let source: _Source[A] => source.start_reading()
    else _Unreachable()
    end

  be end_input(count: U64) =>
    if _phase isnt _Running then return end
    _phase = _Draining
    _records = count
    _sink.drain()

  be drained() =>
    if _phase isnt _Draining then return end
    _phase = _Finished
    _env.out.print("records " + _records.string())

  be startup_failed(reason: String) =>
    match _phase
    | _Connecting | _Binding | _Listening | _Starting => _fail(reason)
    end

  be failed(reason: String) => _fail(reason)

  fun ref _fail(reason: String) =>
    if _phase is _Finished then return end
    let listening = _phase is _Listening
    _phase = _Finished
    _timers.dispose()
    if listening then _socket.close() end
    match _source
    | let source: _Source[A] => source.dispose()
    end
    _sink.dispose()
    _env.err.print(_label + " / " + reason)
    _env.exitcode(1)

class iso _Startup[A: Any val] is time.TimerNotify
  let _run: _Run[A]

  new iso create(run: _Run[A]) => _run = run

  fun ref apply(timer: time.Timer, count: U64): Bool =>
    _run.startup_failed("setup / deadline exceeded")
    false

  fun ref cancel(timer: time.Timer) =>
    _run.startup_failed("setup / timer failed")
