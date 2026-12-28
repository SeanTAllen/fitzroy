use net = "net"

actor _Source is
  (net.TCPConnectionActor & net.ServerLifecycleEventReceiver)
  let _run: _Run
  let _sink: _Writer
  let _driver: _Driver
  var _socket: net.TCPConnection = net.TCPConnection.none()
  embed _frames: _Frames
  embed _deadline: _Deadline = _Deadline
  var _started: Bool = false
  var _failure: (String | None) = None

  new create(
    run: _Run,
    auth: net.TCPServerAuth,
    fd: U32,
    input: _PlainInput iso,
    sink: _Writer,
    framing: _Framing)
  =>
    _run = run
    _sink = sink
    let bound: _PlainInput = consume input
    _driver = bound.driver
    _frames = _Frames(_Limits.bytes(), framing)
    _socket = net.TCPConnection.server(auth, fd, this, this)

  fun ref _connection(): net.TCPConnection => _socket

  fun ref _on_started() =>
    // Startup can still time out while the coordinator waits for ready().
    _socket.mute()
    _run.ready()

  be start_reading() =>
    if _socket.is_closed() then return end
    _started = true
    _socket.unmute()

  fun ref _on_start_failure(reason: net.StartFailureReason) =>
    _run.failed("setup / source connection failed")

  fun ref _on_received(data: Array[U8] iso): net.ReadAction =>
    _frames.receive(consume data)
    // Cancel a completed frame's deadline before a queued expiry can run.
    _advance(true)
    net.KeepReading

  be _resume() => _advance(false)

  fun ref _advance(reading: Bool) =>
    if _socket.is_closed() or _driver.blocked() then return end
    if _driver.pending() then
      _dispatch(_driver.resume())
      return
    end
    match \exhaustive\ _frames.next()
    | let payload: Array[U8] val =>
      if reading then _socket.mute() end
      _deadline.cancel(_socket)
      _dispatch(_driver.start(payload))
    | _Oversized => _fail("input / frame exceeds limit")
    | _InvalidHeader => _fail("input / invalid header")
    | None =>
      if (not _frames.empty()) and (not _deadline.arm(_socket)) then
        _fail("input / timer failed")
      elseif not reading then
        _socket.unmute()
      end
    end

  fun ref _dispatch(action: _Action) =>
    match \exhaustive\ action
    | let output: Array[ByteSeq] val => _sink.write(output, this)
    | let reason: String => _fail(reason)
    | None => _resume()
    end

  be written() =>
    if _driver.written() then _advance(false) end

  fun ref _on_timer(token: net.TimerToken) =>
    if _deadline.fired(token) then _fail("input / deadline exceeded") end

  fun ref _on_timer_failure() => _fail("input / timer failed")

  fun ref _fail(reason: String) =>
    _failure = reason
    _socket.hard_close()

  fun ref _on_closed() =>
    match \exhaustive\ _InputEnd(_started, _driver, _frames, _failure)
    | let count: U64 => _run.end_input(count)
    | let reason: String => _run.failed(reason)
    end

primitive _InputEnd
  fun apply(
    started: Bool,
    driver: _Driver,
    frames: _Frames,
    failure: (String | None))
    : (U64 | String)
  =>
    // A socket error can close the muted connection before the peer
    // handshake completes. No input can finish during setup.
    if not started then return "setup / source connection failed" end
    let unfinished = driver.close()
    match failure
    | let reason: String => reason
    else
      match unfinished
      | let reason: String => reason
      else
        if not frames.empty() then "input / truncated frame"
        else driver.records()
        end
      end
    end

primitive _Limits
  fun bytes(): USize => 1_048_576
  fun description(): USize => 1_048_576
  fun buffers(): USize => 64
