use files = "files"
use net = "net"
use time = "time"

actor _ServeReceiver is (net.TCPListenerActor & _ReceiverService)
  let _auth: net.TCPListenAuth
  let _port: U16
  let _quota: U64
  let _observer: _ReceiverObserver
  embed _startup: _Startup = _Startup(this)
  var _phase: _ServicePhase
  var _socket: net.TCPListener = net.TCPListener.none()

  new create(
    auth: net.TCPListenAuth,
    dir: files.FilePath,
    expected: _Bytes,
    port: U16,
    quota: U64,
    observer: _ReceiverObserver,
    ops: (_LedgerOps iso | None) = None)
  =>
    _auth = auth
    _port = port
    _quota = quota
    _observer = observer
    let opening = recover iso _OpenLedger(dir, expected, consume ops) end
    _phase = _ServiceOpen(consume opening)
    _advance()

  fun ref phase(): _ServicePhase => _phase
  fun ref enter(next: _ServicePhase) => _phase = next
  fun ref setup(): _Startup => _startup
  fun ref arm() => _startup.start()
  fun ref schedule() => _advance()
  fun ref ready(port: U16) => _observer.listening(port)
  fun ref report(result: _ReceiverResult) => _observer.finished(result)
  fun ref cancel(child: net.TCPConnectionActor) => child.dispose()

  fun ref bind() =>
    match net.MakeMaxSpawn(1)
    | let limit: net.MaxSpawn =>
      _socket =
        net.TCPListener(
          _auth, "127.0.0.1", _port.string(), this, net.IP4, limit)
    else _Unreachable()
    end

  fun ref launch(fd: U32, owner: _VerifiedLedger iso): net.TCPConnectionActor =>
    _ReceiverConnection(
      this, net.TCPServerAuth(_auth), fd, consume owner, _quota)

  fun ref close_listener() => _socket.close()
  fun ref _listener(): net.TCPListener => _socket

  fun ref _on_listening() =>
    let addr = _socket.local_address()
    _phase.bound(this, addr.ip4(), addr.port())

  fun ref _on_listen_failure() => _phase.failed(this)
  fun ref _on_closed() => _phase.closed(this)

  fun ref _on_accept(fd: U32): net.TCPConnectionActor ? =>
    _phase.accept(this, fd)?

  be _advance() => _phase.advance(this)
  be started() => _phase.started(this)
  be finished(result: _ReceiverResult) => _phase.finished(this, result)
  be expired(timer: time.Timer tag, fired: Bool) => timeout(timer, fired)
  be dispose() => _phase.stop(this, _ReceiverCancel)
