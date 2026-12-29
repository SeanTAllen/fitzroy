use net = "net"

actor _Sink is
  (net.TCPConnectionActor & net.ClientLifecycleEventReceiver)
  let _run: _SinkOwner
  var _socket: net.TCPConnection = net.TCPConnection.none()
  embed _deadline: _Deadline = _Deadline
  embed _send: _Send = _Send
  var _source: (_Written | None) = None
  var _draining: Bool = false
  var _failure: (String | None) = None

  new create(run: _SinkOwner, auth: net.TCPConnectAuth, config: _Endpoints) =>
    _run = run
    _connect(auth, config.destination, config.service)

  new at(run: _SinkOwner, auth: net.TCPConnectAuth, host: String, port: U16) =>
    _run = run
    _connect(auth, host, port)

  fun ref _connect(auth: net.TCPConnectAuth, host: String, port: U16) =>
    _socket =
      net.TCPConnection.client(auth, host, port.string(), "", this, this)

  fun ref _connection(): net.TCPConnection => _socket

  fun ref _on_connected() => _run.connected()

  fun ref _on_connection_failure(reason: net.ConnectionFailureReason) =>
    _run.failed("setup / sink connection failed")

  be write(output: Array[ByteSeq] val, source: _Written) =>
    if _socket.is_closed() then return end
    if _draining or (not _send.idle()) then _Unreachable() end
    _source = source
    if not _send.offer(output, this) then _fail("output / write failed") end

  fun ref send(data: Array[ByteSeq] val): net.SendResult =>
    _socket.send(data)

  fun ref arm(): Bool => _deadline.arm(_socket)
  fun ref cancel() => _deadline.cancel(_socket)

  fun ref _on_send_accepted(
    token: net.SendToken,
    data: (ByteSeq | ByteSeqIter))
  =>
    _send.accepted(token.id)

  fun ref _on_sent(token: net.SendToken) =>
    // The callback can run inside send().
    if _send.sent(token.id, this) then
      match _source = None
      | let source: _Written => source.written()
      else _Unreachable()
      end
    end

  fun ref _on_unthrottled() =>
    if not _send.flush(this) then _fail("output / write failed") end

  be drain(count: U64) =>
    if _socket.is_closed() or _draining then return end
    if not _send.idle() then _Unreachable() end
    _draining = true
    // The timer survives a graceful close but must start while still open.
    if _deadline.arm(_socket) then _socket.close()
    else _fail("drain / timer failed")
    end

  fun ref _on_timer(token: net.TimerToken) =>
    if not _deadline.fired(token) then return end
    match _send.expired(_draining)
    | let reason: String => _fail(reason)
    end

  fun ref _on_timer_failure() =>
    if _draining then _fail("drain / timer failed")
    else _fail("output / timer failed")
    end

  fun ref _fail(reason: String) =>
    _failure = reason
    _socket.hard_close()

  fun ref _on_closed() =>
    match _CloseReason(_send, _draining, _failure)
    | let reason: String => _run.failed(reason)
    else _run.drained()
    end

primitive _CloseReason
  fun apply(
    send: _Send,
    draining: Bool,
    failure: (String | None))
    : (String | None)
  =>
    let complete = send.close()
    if failure isnt None then failure
    elseif not complete then "output / incomplete write"
    elseif not draining then "output / sink closed"
    end
