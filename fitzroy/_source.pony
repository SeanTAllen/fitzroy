use buffered = "buffered"
use net = "net"

actor _Source[A: Any val] is
  (net.TCPConnectionActor & net.ServerLifecycleEventReceiver)
  let _run: _Run[A]
  let _sink: _Sink[A]
  embed _codec: _Codec[A]
  var _socket: net.TCPConnection = net.TCPConnection.none()
  embed _frames: _Frames
  embed _deadline: _Deadline = _Deadline
  var _waiting: Bool = false
  var _records: U64 = 0
  var _failure: (String | None) = None

  new create(
    run: _Run[A],
    auth: net.TCPServerAuth,
    fd: U32,
    handler: SourceHandler[A],
    encoder: TCPSinkEncoder[A],
    sink: _Sink[A],
    framing: _Framing)
  =>
    _run = run
    _sink = sink
    _codec = _Codec[A](handler, encoder)
    _frames = _Frames(_Limits.bytes(), framing)
    _socket = net.TCPConnection.server(auth, fd, this, this)

  fun ref _connection(): net.TCPConnection => _socket

  fun ref _on_started() =>
    // Startup can still time out while the coordinator waits for ready().
    _socket.mute()
    _run.ready()

  be start_reading() =>
    if not _socket.is_closed() then _socket.unmute() end

  fun ref _on_start_failure(reason: net.StartFailureReason) =>
    _run.failed("setup / source connection failed")

  fun ref _on_received(data: Array[U8] iso): net.ReadAction =>
    _frames.receive(consume data)
    // Cancel a completed frame's deadline before a queued expiry can run.
    _advance(true)
    net.KeepReading

  be _resume() => _advance(false)

  fun ref _advance(reading: Bool) =>
    if _socket.is_closed() or _waiting then return end
    match \exhaustive\ _frames.next()
    | let payload: Array[U8] val =>
      if reading then _socket.mute() end
      _deadline.cancel(_socket)
      match \exhaustive\ _codec(payload)
      | let output: Array[ByteSeq] val =>
        try
          _records = _records +? 1
        else
          _fail("input / record count overflow")
          return
        end
        if output.size() == 0 then
          _resume()
        else
          _waiting = true
          _sink.write(output, this)
        end
      | let reason: String => _fail(reason)
      end
    | _Oversized => _fail("input / frame exceeds limit")
    | _InvalidHeader => _fail("input / invalid header")
    | None =>
      if (not _frames.empty()) and (not _deadline.arm(_socket)) then
        _fail("input / timer failed")
      elseif not reading then
        _socket.unmute()
      end
    end

  be written() =>
    if _waiting then
      _waiting = false
      _advance(false)
    end

  fun ref _on_timer(token: net.TimerToken) =>
    if _deadline.fired(token) then _fail("input / deadline exceeded") end

  fun ref _on_timer_failure() => _fail("input / timer failed")

  fun ref _fail(reason: String) =>
    _failure = reason
    _socket.hard_close()

  fun ref _on_closed() =>
    match _failure
    | let reason: String => _run.failed(reason)
    else
      if _waiting then _run.failed("output / incomplete write")
      elseif not _frames.empty() then _run.failed("input / truncated frame")
      else _run.end_input(_records)
      end
    end

primitive _Limits
  fun bytes(): USize => 1_048_576
  fun buffers(): USize => 64

class _Codec[A: Any val]
  let _handler: SourceHandler[A]
  let _encoder: TCPSinkEncoder[A]

  new create(handler: SourceHandler[A], encoder: TCPSinkEncoder[A]) =>
    _handler = handler
    _encoder = encoder

  fun apply(payload: Array[U8] val): (Array[ByteSeq] val | String) =>
    try
      let value = _handler.decode(payload)?
      // An encoder can return its own buffers without draining the writer.
      let chunks = _encoder(value, buffered.Writer)
      if chunks.size() > _Limits.buffers() then
        return "output / too many buffers"
      end
      var remaining = _Limits.bytes()
      var empty: USize = 0
      for chunk in chunks.values() do
        if chunk.size() > remaining then return "output / record too large" end
        remaining = remaining - chunk.size()
        if chunk.size() == 0 then empty = empty + 1 end
      end
      if empty == 0 then return chunks end
      let output = recover trn Array[ByteSeq](chunks.size() - empty) end
      for chunk in chunks.values() do
        if chunk.size() > 0 then output.push(chunk) end
      end
      consume output
    else
      "input / decode failed"
    end
