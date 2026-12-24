use net = "net"

actor _Session is (net.TCPConnectionActor & net.ServerLifecycleEventReceiver)
  let _owner: Main
  var _socket: net.TCPConnection = net.TCPConnection.none()
  embed _frames: _Frames = _Frames(1_048_576)
  embed _send: _Send = _Send
  var _records: USize = 0
  var _failure: (String | None) = None

  new create(owner: Main, auth: net.TCPServerAuth, fd: U32) =>
    _owner = owner
    _socket = net.TCPConnection.server(auth, fd, this, this)

  fun ref _connection(): net.TCPConnection => _socket

  fun ref _on_started() => _owner.ready()

  fun ref _on_start_failure(reason: net.StartFailureReason) =>
    _owner.finished("connection failed", 0)

  fun ref _on_received(data: Array[U8] iso): net.ReadAction =>
    _socket.mute()
    _frames.receive(consume data)
    _pump()
    net.KeepReading

  be _pump() =>
    if _socket.is_closed() or (not _send.idle()) then return end
    match \exhaustive\ _frames.next()
    | let payload: Array[U8] val =>
      _records = _records + 1
      if payload.size() == 0 then
        _pump()
      else
        if not _send.offer(payload, _socket) then _unavailable() end
      end
    | _Oversized =>
      _failure = "frame exceeds limit"
      _socket.hard_close()
    | None => _socket.unmute()
    end

  fun ref _on_unthrottled() =>
    if not _send.flush(_socket) then _unavailable() end

  fun ref _unavailable() =>
    _failure = "connection unavailable"
    _socket.hard_close()

  fun ref _on_send_accepted(
    token: net.SendToken,
    data: (ByteSeq | ByteSeqIter))
  =>
    _send.accepted(token.id)

  fun ref _on_sent(token: net.SendToken) =>
    // Completion can run inside send(). Resume on a fresh actor turn.
    if _send.sent(token.id) then _pump() end

  fun ref _on_closed() =>
    _owner.finished(_CloseReason(_send, _frames, _failure), _records)

primitive _CloseReason
  fun apply(
    send: _Send,
    frames: _Frames,
    failure: (String | None))
    : (String | None)
  =>
    let complete = send.close()
    if failure isnt None then failure
    elseif not complete then "output incomplete"
    elseif not frames.empty() then "truncated frame"
    end
