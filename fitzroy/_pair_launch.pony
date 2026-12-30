use files = "files"
use net = "net"
use time = "time"

actor _PairLaunch is (net.TCPListenerActor & _PairLaunchHost)
  let _root: AmbientAuth
  let _role: _CoordRole
  let _port: U16
  let _observer: _PairObserver
  embed _startup: _Startup = _Startup(this)
  embed _state: _PairStartup
  var _socket: net.TCPListener = net.TCPListener.none()

  new listen(
    root: AmbientAuth,
    dir: files.FilePath,
    spec: _CommittedCoordSpec,
    cluster: _Bytes,
    port: U16,
    observer: _PairObserver,
    ops: (_LedgerOps iso | None) = None)
  =>
    _root = root
    _role = _CoordListenerRole
    _port = port
    _observer = observer
    _state = _PairStartup(_role)
    _state.open(this, dir, spec, cluster, port, consume ops)

  new connect(
    root: AmbientAuth,
    dir: files.FilePath,
    spec: _CommittedCoordSpec,
    cluster: _Bytes,
    port: U16,
    observer: _PairObserver,
    ops: (_LedgerOps iso | None) = None)
  =>
    _root = root
    _role = _CoordConnectorRole
    _port = port
    _observer = observer
    _state = _PairStartup(_role)
    _state.open(this, dir, spec, cluster, port, consume ops)

  fun ref setup(): _Startup => _startup
  fun ref arm() => _startup.start()
  fun ref cancel(child: net.TCPConnectionActor) => child.dispose()
  fun ref schedule() => _advance()
  be _advance() => _state.advance(this)

  fun ref bind() =>
    match net.MakeMaxSpawn(1)
    | let limit: net.MaxSpawn =>
      _socket =
        net.TCPListener(
          net.TCPListenAuth(_root),
          "127.0.0.1",
          _port.string(),
          this,
          net.IP4,
          limit)
    else _Unreachable()
    end

  fun ref listening(port: U16) => _observer.peer_listening(port)
  fun ref close_listener() => _socket.close()
  fun ref _listener(): net.TCPListener => _socket

  fun ref _on_listening() =>
    let addr = _socket.local_address()
    _state.bound(this, addr.ip4(), addr.port())

  fun ref _on_listen_failure() => _state.failed(this)
  fun ref _on_closed() => _state.closed(this)

  fun ref _on_accept(fd: U32): net.TCPConnectionActor ? =>
    _state.accept(this, fd)?

  fun ref accept(fd: U32, store: _VerifiedPairStore iso)
    : net.TCPConnectionActor
  =>
    _PairAccepted(this, _root, fd, consume store)

  fun ref dial(store: _VerifiedPairStore iso): net.TCPConnectionActor =>
    _PairDial(this, _root, _port, consume store)

  be query(client: _StatusClient, request: _WorkerQuery) =>
    match \exhaustive\ _state.worker()
    | let child: (_PairDial | _PairAccepted) => child.query(client, request)
    | _Finished => client.dispose()
    | None => _PairReply(client, request, _BeforePair)
    end

  be started(child: net.TCPConnectionActor) => _state.started(this, child)

  be bound(child: _PairDial, port: U16) =>
    if _state.live(child) then _observer.sender_listening(port) end

  be ready(child: _PairDial) =>
    if _state.live(child) then _observer.sender_ready() end

  be finished(child: net.TCPConnectionActor, result: _PairResult) =>
    _state.settled(this, child, result)

  fun ref report(result: _PairResult) =>
    _observer.worker_finished(_role, result)

  be expired(timer: time.Timer tag, fired: Bool) =>
    _state.expired(this, timer, fired)

  be dispose() => _state.stop(this, "peer / cancelled")
