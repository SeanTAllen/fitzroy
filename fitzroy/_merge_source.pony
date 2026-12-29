use net = "net"

actor _MergeSource is
  (net.TCPConnectionActor & net.ServerLifecycleEventReceiver)
  let _run: _MergeOwner
  let _side: _InputSide
  var _socket: net.TCPConnection = net.TCPConnection.none()
  embed _frames: _Frames
  embed _deadline: _Deadline = _Deadline
  var _started: Bool = false
  var _stopped: Bool = false

  new create(
    run: _MergeOwner,
    side: _InputSide,
    auth: net.TCPServerAuth,
    fd: U32,
    framing: _Framing)
  =>
    _run = run
    _side = side
    _frames = _Frames(_Limits.bytes(), framing)
    _socket = net.TCPConnection.server(auth, fd, this, this)

  fun ref _connection(): net.TCPConnection => _socket

  fun ref _on_started() =>
    _socket.mute()
    _run.started(_side, this)

  fun ref _on_start_failure(reason: net.StartFailureReason) =>
    _fail("setup / source connection failed")

  be credit() =>
    if _stopped or _socket.is_closed() then return end
    _started = true
    _advance(false)

  fun ref _on_received(data: Array[U8] iso): net.ReadAction =>
    _frames.receive(consume data)
    _advance(true)
    net.KeepReading

  fun ref _advance(reading: Bool) =>
    match \exhaustive\ _frames.next()
    | let payload: _Bytes =>
      if reading then _socket.mute() end
      _deadline.cancel(_socket)
      _run.frame(_side, payload)
    | _Oversized => _fail("input / frame exceeds limit")
    | _InvalidHeader => _fail("input / invalid header")
    | None =>
      if (not _frames.empty()) and (not _deadline.arm(_socket)) then
        _fail("input / timer failed")
      elseif not reading then
        _socket.unmute()
      end
    end

  fun ref _on_timer(token: net.TimerToken) =>
    if _deadline.fired(token) then _fail("input / deadline exceeded") end

  fun ref _on_timer_failure() => _fail("input / timer failed")

  fun ref _on_closed() =>
    if _stopped then return end
    if not _started then _fail("setup / source connection failed")
    elseif not _frames.empty() then _fail("input / truncated frame")
    else
      _stopped = true
      _run.ended(_side)
    end

  fun ref _fail(reason: String) =>
    if _stopped then return end
    _stopped = true
    _run.failed(_side.label() + " / " + reason)
    _socket.hard_close()

  be abort() =>
    _stopped = true
    _socket.hard_close()
