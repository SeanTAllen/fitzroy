use net = "net"
use time = "time"

actor _Source is
  (net.TCPConnectionActor & net.ServerLifecycleEventReceiver)
  let _group: (_FramePace | None)
  let _schedule: (_WindowSchedule | None)
  var _ending: Bool = false
  var _aborted: Bool = false
  var _resuming: Bool = false
  let _run: _Run
  let _sink: _PlainWriter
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
    sink: _PlainWriter,
    framing: _Framing)
  =>
    _run = run
    _sink = sink
    let bound: _PlainInput = consume input
    _driver = bound.driver
    _group = if bound.expanding then _FramePace end
    _schedule =
      match _driver.windows()
      | let control: _WindowControl => _WindowSchedule(this, _driver, control)
      end
    _frames = _Frames(_Limits.bytes(), framing)
    _socket = net.TCPConnection.server(auth, fd, this, this)

  be entity_count_query(client: _StatusClient) =>
    client.entities(_driver.key_counts())

  fun ref _connection(): net.TCPConnection => _socket

  fun ref _on_started() =>
    // Startup can still time out while the coordinator waits for ready().
    _socket.mute()
    _run.ready()

  be start_reading() =>
    if _socket.is_closed() then return end
    _started = true
    match _schedule
    | let schedule: _WindowSchedule => schedule.arm()
    end
    _socket.unmute()

  fun ref _on_start_failure(reason: net.StartFailureReason) =>
    _run.failed("setup / source connection failed")

  fun ref _on_received(data: Array[U8] iso): net.ReadAction =>
    _frames.receive(consume data)
    // Cancel a completed frame's deadline before a queued expiry can run.
    _advance(true)
    net.KeepReading

  be _resume() =>
    _resuming = false
    _advance(false)

  be expired(timer: time.Timer tag, fired: Bool) =>
    match _schedule
    | let schedule: _WindowSchedule =>
      if not schedule.take(timer) then return end
      if not fired then
        _fail("window / timer failed")
      elseif (not _resuming) and _driver.idle() then
        if _deadline.active() then
          _deadline.cancel(_socket)
          if not schedule.budget.pause(time.Time.nanos()) then
            _fail("input / deadline exceeded")
            return
          end
        end
        _socket.mute()
        _advance(false)
      end
    end

  fun ref _advance(reading: Bool) =>
    if _driver.blocked() or (_socket.is_closed() and (not _ending)) then
      return
    end
    match _group
    | let group: _FramePace if group.active() =>
      let done = not _driver.pending()
      if done or group.due(time.Time.nanos()) then
        match _sink
        | let peer: _Connect =>
          group.offer(done, time.Time.nanos())
          peer.boundary(_driver.records(), done, this)
        else _Unreachable()
        end
        return
      end
    end
    if _driver.pending() then
      _dispatch(_driver.resume())
      return
    end
    if _ending then
      _finish()
      return
    end
    match _schedule
    | let schedule: _WindowSchedule if schedule.poll() =>
      _dispatch(_driver.resume())
      return
    end
    match \exhaustive\ _frames.next()
    | let payload: Array[U8] val =>
      if reading then _socket.mute() end
      if _deadline.active() then
        _deadline.cancel(_socket)
        match _schedule
        | let schedule: _WindowSchedule => schedule.budget.reset()
        end
      end
      _dispatch(_driver.start(payload))
    | _Oversized => _fail("input / frame exceeds limit")
    | _InvalidHeader => _fail("input / invalid header")
    | None =>
      if (not _frames.empty()) and (not _arm_read()) then
        _fail("input / timer failed")
      elseif not reading then
        _socket.unmute()
      end
    end

  fun ref _arm_read(): Bool =>
    if _deadline.active() then return true end
    match _schedule
    | let schedule: _WindowSchedule =>
      _deadline.arm(_socket, schedule.budget.resume(time.Time.nanos()))
    else _deadline.arm(_socket)
    end

  fun ref _dispatch(action: _Action) =>
    match \exhaustive\ action
    | let output: (_SinkBuffers | _Batch) =>
      match _group
      | let group: _FramePace => group.data(time.Time.nanos())
      end
      _DispatchOutput(_sink, output, this)
    | let reason: String => _fail(reason)
    | None =>
      _resuming = true
      _resume()
    end

  be boundary_sent() =>
    if _aborted or _socket.is_closed() then return end
    match _group
    | let group: _FramePace =>
      group.sent()
      _advance(false)
    else _Unreachable()
    end

  be written() =>
    if _driver.written() then _advance(false) end

  fun ref _on_timer(token: net.TimerToken) =>
    if _deadline.fired(token) then _fail("input / deadline exceeded") end

  fun ref _on_timer_failure() => _fail("input / timer failed")

  fun ref _fail(reason: String) =>
    _failure = reason
    if _ending then _finish() else _socket.hard_close() end

  be abort() =>
    _aborted = true
    match _schedule
    | let schedule: _WindowSchedule => schedule.abort()
    else _driver.close()
    end
    _socket.hard_close()

  fun ref _on_closed() =>
    if _aborted then return end
    match _group
    | let group: _FramePace if group.active() and (_failure is None) =>
      _failure = "input / unfinished merge frame"
    end
    match _schedule
    | let schedule: _WindowSchedule =>
      if schedule.finish(_started and (_failure is None) and _frames.empty())
      then
        _ending = true
        _advance(false)
        return
      end
    end
    _finish()

  fun ref _finish() =>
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
