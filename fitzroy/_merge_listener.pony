use net = "net"

actor _MergeListener is net.TCPListenerActor
  let _run: _MergeOwner
  let _auth: net.TCPListenAuth
  let _side: _InputSide
  let _config: _Endpoints
  var _socket: net.TCPListener = net.TCPListener.none()
  var _source: (_MergeSource | None) = None
  var _stopped: Bool = false

  new create(
    run: _MergeOwner,
    root: AmbientAuth,
    side: _InputSide,
    config: _Endpoints)
  =>
    _run = run
    _auth = net.TCPListenAuth(root)
    _side = side
    _config = config
    match net.MakeMaxSpawn(1)
    | let limit: net.MaxSpawn =>
      _socket =
        net.TCPListener(
          _auth, config.host, config.port.string(), this where limit = limit)
    else _Unreachable()
    end

  fun ref _listener(): net.TCPListener => _socket

  fun ref _on_listening() =>
    if _stopped then
      _socket.close()
      return
    end
    try
      (_, let port) = _socket.local_address().name()?
      _run.bound(_side, port)
    else _fail("setup / cannot read listener address")
    end

  fun ref _on_listen_failure() => _fail("setup / listen failed")

  fun ref _on_closed() =>
    if _source is None then _fail("setup / listener closed") end

  fun ref _on_accept(fd: U32): _MergeSource ? =>
    if _stopped or (_source isnt None) then error end
    let source =
      _MergeSource(
        _run, _side, net.TCPServerAuth(_auth), fd, _config.framing)
    _source = source
    source

  fun ref _fail(reason: String) =>
    if not _stopped then _run.failed(_side.label() + " / " + reason) end

  be abort() =>
    _stopped = true
    _socket.close()
    match _source
    | let source: _MergeSource => source.abort()
    end
