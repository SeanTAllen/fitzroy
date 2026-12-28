use net = "net"
use time = "time"

actor _SenderListener is (net.TCPListenerActor & _InputLifecycle)
  let _source: _ReplaySource
  let _observer: _InputObserver
  let _bind: _SenderBind
  embed _control: _SenderControl
  embed _startup: _Startup = _Startup(this)
  var _socket: net.TCPListener = net.TCPListener.none()

  new create(
    source: _ReplaySource,
    observer: _InputObserver,
    bind: _SenderBind)
  =>
    _source = source
    _observer = observer
    _bind = bind
    _control = _SenderControl(source)
    _startup.start()
    match net.MakeMaxSpawn(1)
    | let limit: net.MaxSpawn =>
      _socket =
        net.TCPListener(
          bind.auth, bind.host, bind.port.string(), this where limit = limit)
    else _Unreachable()
    end

  fun ref _listener(): net.TCPListener => _socket

  fun ref _on_listening() => _control.bound(this)

  fun ref _on_listen_failure() => _control.fail(this, "setup / listen failed")

  fun ref _on_closed() => _control.closed(this)

  fun ref _on_accept(fd: U32): _ReplaySource ? =>
    _control.accept(this, fd)?
    _source

  be expired(timer: time.Timer tag, fired: Bool) =>
    _control.expired(this, timer, fired)

  be input_ready(source: _ReplaySource) => _control.ready(this, source)

  be input_settled(source: _ReplaySource, result: (_InputTurn | String)) =>
    _control.settled(this, source, result)

  fun ref announce() ? =>
    (_, let port) = _socket.local_address().name()?
    _bind.address.input_listening(_source, port.u16()?)

  fun ref attach(fd: U32) =>
    _source.attach(net.TCPServerAuth(_bind.auth), fd)

  fun ref close_listener() => _socket.close()
  fun ref setup(): _Startup => _startup
  fun ref stop(reason: String) => _source.stop(reason)

  fun ref begin_input() =>
    _observer.input_ready(_source)
    _source.start_reading()

  fun ref report(result: (_InputTurn | String)) =>
    _observer.input_settled(_source, result)
