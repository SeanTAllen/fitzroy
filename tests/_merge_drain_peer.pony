use buffered = "buffered"
use net = "net"

// Delay final confirmation until the listener answers all three status
// queries after the sink drains.
actor \nodoc\ _MergeDrainPeer is
  (net.TCPConnectionActor & net.ClientLifecycleEventReceiver)
  let _owner: _TotalsProbe
  let _root: AmbientAuth
  embed _checks: _StatusChecks
  embed _input: buffered.Reader = buffered.Reader
  var _socket: net.TCPConnection = net.TCPConnection.none()
  var _length: USize = 0
  var _hello: Bool = false
  var _confirmed: Bool = false

  new create(
    owner: _TotalsProbe,
    root: AmbientAuth,
    port: String,
    status: String)
  =>
    _owner = owner
    _root = root
    _checks = _StatusChecks.drained_totals(status)
    _socket =
      net.TCPConnection.client(
        net.TCPConnectAuth(root), "127.0.0.1", port, "", this, this)

  fun ref _connection(): net.TCPConnection => _socket

  fun ref _on_connection_failure(reason: net.ConnectionFailureReason) =>
    _owner.failed("drain peer connection failed")

  fun ref _on_received(data: Array[U8] iso): net.ReadAction =>
    _input.append(consume data)
    try
      while true do
        if _length == 0 then
          if _input.size() < 4 then break end
          _length = _input.u32_be()?.usize()
          if (_length < 3) or (_length > 65536) then error end
        end
        if _input.size() < _length then break end
        let body = String.from_array(_input.block(_length)?)
        _length = 0
        _message(body)?
      end
    else
      _owner.failed("invalid drain peer message")
    end
    net.KeepReading

  fun ref _message(body: String) ? =>
    if not _hello then
      if not body.at(String.from_array([0x93; 1; 2])) then error end
      _hello = true
      let writer = buffered.Writer
      writer.u32_be(body.size().u32())
      writer.write(body)
      match _socket.send(_WireBytes(writer.done()))
      | let _: net.SendError => error
      end
      return
    end
    match body
    | String.from_array([0x92; 1; 3]) => _send([0; 0; 0; 3; 0x92; 1; 4])
    | String.from_array([0x92; 1; 10]) => _send([0; 0; 0; 5; 0x94; 1; 7; 0; 0])
    | String.from_array([0x94; 1; 11; 0; 0]) => None
    | String.from_array([0x94; 1; 8; 0; 0]) =>
      if not _checks.start_next(this, _root) then error end
    else error
    end

  fun ref _send(bytes: Array[U8] val) =>
    match _socket.send(bytes)
    | let _: net.SendError => _owner.failed("drain peer send failed")
    end

  be failed(reason: String) => _owner.failed(reason)

  be status_received() =>
    if not _checks.start_next(this, _root) then
      _confirmed = true
      _send([0; 0; 0; 5; 0x94; 1; 9; 0; 0])
      _socket.close()
    end

  fun ref _on_closed() =>
    if _confirmed then _owner.peer_confirmed()
    else _owner.failed("closed before confirmation")
    end
