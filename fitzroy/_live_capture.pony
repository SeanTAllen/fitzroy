use net = "net"

actor \nodoc\ _LiveCapture is
  (net.TCPConnectionActor & net.ClientLifecycleEventReceiver)
  let _owner: _LiveOwner
  let _bytes: _Bytes
  var _socket: net.TCPConnection = net.TCPConnection.none()
  var _sent: Bool = false
  var _receipt: Bool = false

  new create(
    owner: _LiveOwner,
    auth: net.TCPConnectAuth,
    port: String,
    bytes: _Bytes)
  =>
    _owner = owner
    _bytes = bytes
    _socket = net.TCPConnection.client(auth, "127.0.0.1", port, "", this, this)

  fun ref _connection(): net.TCPConnection => _socket

  fun ref _on_connection_failure(reason: net.ConnectionFailureReason) =>
    _owner.failed("connect")

  fun ref _on_connected() =>
    if _socket.send(_bytes) isnt net.SendAccepted then
      _owner.failed("output")
      _socket.hard_close()
    end

  fun ref _on_sent(token: net.SendToken) =>
    _sent = true
    _socket.close()

  fun ref _on_received(data: Array[U8] iso): net.ReadAction =>
    if _receipt or (String.from_array(consume data) != "Y") then
      _owner.failed("receipt")
      _socket.hard_close()
    else _receipt = true
    end
    net.KeepReading

  fun ref _on_closed() =>
    if _sent and _receipt then _owner.confirm(this)
    else _owner.failed("receipt")
    end

  be abort() => _socket.hard_close()
