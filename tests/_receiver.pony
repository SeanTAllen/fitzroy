use net = "net"

actor \nodoc\ _Receiver is net.TCPListenerActor
  let _probe: _ReceiverOwner
  let _auth: net.TCPListenAuth
  let _stall: Bool
  let _keep_bound: Bool
  var _socket: net.TCPListener = net.TCPListener.none()
  var _collector: (_Collector | None) = None
  var _check: (_UnusedProbe | None) = None
  var _stopped: Bool = false
  var _released: Bool = false

  new create(
    probe: _ReceiverOwner,
    auth: net.TCPListenAuth,
    stall: Bool,
    keep_bound: Bool = false)
  =>
    _keep_bound = keep_bound
    _probe = probe
    _auth = auth
    _stall = stall
    _socket = net.TCPListener(auth, "127.0.0.1", "0", this)

  fun ref _listener(): net.TCPListener => _socket

  fun ref _on_listening() =>
    if _stopped then _socket.close()
    else _probe.listened(_socket.local_address().port())
    end

  fun ref _on_listen_failure() => _probe.failed("receiver listen failed")

  fun ref _on_accept(fd: U32): _Collector ? =>
    if _stopped or (_collector isnt None) then error end
    let auth = net.TCPServerAuth(_auth)
    let collector =
      match _check
      | let probe: _UnusedProbe => _Collector(probe, auth, fd, false)
      else _Collector(_probe, auth, fd, _stall and not _released)
      end
    _collector = collector
    if not _keep_bound then dispose() end
    collector

  be release() =>
    _released = true
    match _collector
    | let collector: _Collector => collector.release()
    end

  be verify_unused(root: AmbientAuth) =>
    if _stopped or (_check isnt None) then return end
    let owner = _probe
    if _collector isnt None then owner.failed("unexpected sink connection")
    else
      _check =
        _UnusedProbe(
          root,
          _socket.local_address().port(),
          {() => owner.receiver_closed() },
          {(reason: String) => owner.failed(reason) })
    end

  be shutdown() =>
    _stopped = true
    _socket.close()
    match _collector
    | let collector: _Collector => collector.dispose()
    end

actor \nodoc\ _Collector is
  (net.TCPConnectionActor & net.ServerLifecycleEventReceiver)
  let _probe: _ReceiverOwner
  var _stall: Bool
  var _socket: net.TCPConnection = net.TCPConnection.none()

  new create(
    probe: _ReceiverOwner,
    auth: net.TCPServerAuth,
    fd: U32,
    stall: Bool)
  =>
    _probe = probe
    _stall = stall
    _socket = net.TCPConnection.server(auth, fd, this, this)

  fun ref _connection(): net.TCPConnection => _socket

  fun ref _on_started() =>
    if _stall then _socket.mute() end
    _probe.receiver_ready()

  fun ref _on_start_failure(reason: net.StartFailureReason) =>
    _probe.failed("receiver connection failed")

  fun ref _on_received(data: Array[U8] iso): net.ReadAction =>
    _probe.received(String.from_iso_array(consume data))
    net.KeepReading

  fun ref _on_closed() => _probe.receiver_closed()

  be release() =>
    if _stall then
      _stall = false
      _socket.unmute()
    end
