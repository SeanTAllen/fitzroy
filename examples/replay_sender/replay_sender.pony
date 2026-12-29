"""
Send lines or length-prefixed frames from a file to a Fitzroy replayable
source with version 1 of the MessagePack replay protocol.
"""
use buffered = "buffered"
use files = "files"
use m = "msgpack"
use net = "net"

actor Main
  new create(env: Env) =>
    try
      let binary =
        match env.args.size()
        | 5 => false
        | 6 if env.args(5)? == "u32-be" => true
        else error
        end
      let host = env.args(1)?
      let port_arg = env.args(2)?
      let port = port_arg.u16()?
      if (port == 0) or (port.string() != port_arg) then error end
      let file_arg = env.args(3)?
      let stream_id = env.args(4)?
      if (stream_id.size() == 0) or (stream_id.size() > 1_048_576) then
        error
      end
      let path = files.FilePath(files.FileAuth(env.root), file_arg)
      match \exhaustive\ _LoadFrames(path, binary)
      | let frames: Array[Array[U8] val] iso =>
        _ReplaySender(
          env,
          net.TCPConnectAuth(env.root),
          host,
          port,
          stream_id,
          consume frames)
      | let err: String =>
        env.err.print("replay_sender: " + err)
        env.exitcode(1)
      end
    else
      env.err.print("usage: replay_sender HOST PORT FILE STREAM_ID [u32-be]")
      env.exitcode(1)
    end

primitive _LoadFrames
  fun apply(path: files.FilePath, binary: Bool)
    : (Array[Array[U8] val] iso^ | String)
  =>
    let file =
      match files.OpenFile(path)
      | let f: files.File => f
      else return "cannot open file"
      end
    let max_frame: USize = 1_048_576
    if binary then
      let result = _LengthPrefixed(file, max_frame)
      file.dispose()
      return consume result
    end
    let empty: Array[U8] val = []
    let frames = recover iso Array[Array[U8] val] end
    var current: (Array[U8] iso | None) = None
    while true do
      let chunk: Array[U8] val = file.read(65_536)
      if chunk.size() == 0 then
        let status = file.errno()
        file.dispose()
        if (status isnt files.FileEOF) and (status isnt files.FileOK) then
          return "read failed"
        end
        match consume current
        | let tail: Array[U8] iso =>
          if tail.size() > 0 then frames.push(consume tail) end
        end
        return consume frames
      end
      var start: USize = 0
      var i: USize = 0
      while i < chunk.size() do
        let is_nl =
          try chunk(i)? == 10
          else false
          end
        if is_nl then
          let span = i - start
          match \exhaustive\ current = None
          | let buf: Array[U8] iso =>
            if span > (max_frame - buf.size()) then
              file.dispose()
              return "frame exceeds 1 MiB limit"
            end
            if span > 0 then buf.copy_from(chunk, start, buf.size(), span) end
            frames.push(consume buf)
          | None =>
            if span > max_frame then
              file.dispose()
              return "frame exceeds 1 MiB limit"
            end
            if span == 0 then
              frames.push(empty)
            else
              let line = recover iso Array[U8](span) end
              line.copy_from(chunk, start, 0, span)
              frames.push(consume line)
            end
          end
          start = i + 1
        end
        i = i + 1
      end
      let rem = chunk.size() - start
      if rem > 0 then
        match \exhaustive\ current = None
        | let buf: Array[U8] iso =>
          if rem > (max_frame - buf.size()) then
            file.dispose()
            return "frame exceeds 1 MiB limit"
          end
          buf.copy_from(chunk, start, buf.size(), rem)
          current = consume buf
        | None =>
          if rem > max_frame then
            file.dispose()
            return "frame exceeds 1 MiB limit"
          end
          let buf = recover iso Array[U8](rem) end
          buf.copy_from(chunk, start, 0, rem)
          current = consume buf
        end
      end
    end
    file.dispose()
    consume frames

primitive _LengthPrefixed
  fun apply(file: files.File, max_frame: USize)
    : (Array[Array[U8] val] iso^ | String)
  =>
    let empty: Array[U8] val = []
    let input = m.ZeroCopyReader
    let min_space = Array[U8](1).space()
    let frames = recover iso Array[Array[U8] val] end
    try
      while true do
        let chunk: Array[U8] val = file.read(65_536)
        if chunk.size() == 0 then
          if file.errno() isnt files.FileEOF then return "read failed" end
          if input.size() != 0 then return "truncated frame" end
          return consume frames
        end
        var first_view = frames.size()
        var copy_bytes: USize = 0
        input.append(chunk)
        while input.size() >= 4 do
          let size = input.peek_u32_be()?.usize()
          if size > max_frame then return "frame exceeds 1 MiB limit" end
          if input.size() < (4 + size) then break end
          input.skip(4)?
          if size == 0 then frames.push(empty)
          else
            // Only the first body can start in a previous read. The reader
            // copies that body and returns views for the rest of this read.
            if input.size() > chunk.size() then
              first_view = frames.size() + 1
            else
              copy_bytes = copy_bytes + size.max(min_space)
            end
            frames.push(input.block(size)?)
          end
        end
        // A small view can keep the whole read alive.
        if (copy_bytes > 0) and (copy_bytes < ((chunk.space() * 15) / 16)) then
          while first_view < frames.size() do
            let body = frames(first_view)?
            if body.size() > 0 then frames(first_view)? = body.clone() end
            first_view = first_view + 1
          end
        end
      end
    else
      return "internal framing error"
    end
    consume frames

primitive _SenderWire
  fun version(): U64 => 1
  fun resume_limit(): USize => 1_048_576 + 5 + (3 * 9) + 5
  fun checkpointed_limit(): USize => 5 + (3 * 9)

  fun encode_data(frame: U64, body: Array[U8] val): Array[ByteSeq] val ? =>
    let out: buffered.Writer = buffered.Writer
    m.MessagePackEncoder.array(out, 4)
    m.MessagePackEncoder.uint(out, version())
    m.MessagePackEncoder.uint(out, 2)
    m.MessagePackEncoder.uint(out, frame)
    m.MessagePackEncoder.bin(out, body)?
    _frame(out)

  fun encode_end(last_frame: U64): Array[ByteSeq] val =>
    let out: buffered.Writer = buffered.Writer
    m.MessagePackEncoder.array(out, 3)
    m.MessagePackEncoder.uint(out, version())
    m.MessagePackEncoder.uint(out, 3)
    m.MessagePackEncoder.uint(out, last_frame)
    _frame(out)

  fun encode_unavailable(earliest: U64): Array[ByteSeq] val =>
    let out: buffered.Writer = buffered.Writer
    m.MessagePackEncoder.array(out, 3)
    m.MessagePackEncoder.uint(out, version())
    m.MessagePackEncoder.uint(out, 4)
    m.MessagePackEncoder.uint(out, earliest)
    _frame(out)

  fun _frame(body: buffered.Writer): Array[ByteSeq] val =>
    let prefix: buffered.Writer = buffered.Writer
    prefix.u32_be(body.size().u32())
    let chunks = prefix.done()
    chunks.append(body.done())
    consume chunks

  fun decode_resume(data: Array[U8] val): ((U64, String) | String) =>
    if data.size() > resume_limit() then return "frame exceeds limit" end
    try
      let input = m.ZeroCopyReader
      input.append(data)
      if m.MessagePackZeroCopyDecoder.array(input)? != 4 then
        return "invalid resume message"
      end
      if m.MessagePackZeroCopyDecoder.uint(input)? != version() then
        return "unsupported replay protocol version"
      end
      if m.MessagePackZeroCopyDecoder.uint(input)? != 1 then
        return "expected resume message"
      end
      let pos = m.MessagePackZeroCopyDecoder.uint(input)?
      let id = m.MessagePackZeroCopyDecoder.byte_array(input)?
      if input.size() != 0 then return "invalid resume message" end
      (pos, String.from_array(id))
    else
      "invalid resume message"
    end

  fun decode_checkpointed(data: Array[U8] val): (U64 | String) =>
    if data.size() > checkpointed_limit() then return "frame exceeds limit" end
    try
      let input = m.ZeroCopyReader
      input.append(data)
      if m.MessagePackZeroCopyDecoder.array(input)? != 3 then
        return "invalid checkpointed message"
      end
      if m.MessagePackZeroCopyDecoder.uint(input)? != version() then
        return "unsupported replay protocol version"
      end
      if m.MessagePackZeroCopyDecoder.uint(input)? != 5 then
        return "expected checkpointed message"
      end
      let pos = m.MessagePackZeroCopyDecoder.uint(input)?
      if input.size() != 0 then return "invalid checkpointed message" end
      pos
    else
      "invalid checkpointed message"
    end

class _InboundBuffer
  var _buf: Array[U8] iso = recover iso Array[U8] end
  var _pending: USize = 0

  fun ref receive(data: Array[U8] iso) =>
    if _buf.size() == 0 then
      _buf = consume data
    else
      let bytes: Array[U8] val = consume data
      _buf.copy_from(bytes, 0, _buf.size(), bytes.size())
    end

  fun ref empty(): Bool => (_pending == 0) and (_buf.size() == 0)

  fun ref next(limit: USize): (Array[U8] val | String | None) =>
    if _pending == 0 then
      if _buf.size() < 4 then return None end
      let len: USize =
        try
          let raw = _buf.read_u32(0)?
          _buf.trim_in_place(4)
          ifdef littleendian then raw.bswap().usize() else raw.usize() end
        else
          return "invalid length prefix"
        end
      if len > limit then return "frame exceeds limit" end
      if len == 0 then return recover val Array[U8] end end
      _pending = len
    end
    if _buf.size() < _pending then return None end
    let count = _pending = 0
    let buffer = _buf = recover iso Array[U8] end
    (let bytes, _buf) = (consume buffer).chop(count)
    consume bytes

primitive _SenderWaitingResume
primitive _SenderStreaming
primitive _SenderEndSent
primitive _SenderSendingUnavail
primitive _SenderFailed

type _SenderPhase is
  ( _SenderWaitingResume
  | _SenderStreaming
  | _SenderEndSent
  | _SenderSendingUnavail
  | _SenderFailed )

class val _PendingData
  let frame: U64
  let bytes: Array[ByteSeq] val

  new val create(frame': U64, bytes': Array[ByteSeq] val) =>
    frame = frame'
    bytes = bytes'

class val _PendingEnd
  let bytes: Array[ByteSeq] val

  new val create(bytes': Array[ByteSeq] val) => bytes = bytes'

type _PendingOutbound is (_PendingData | _PendingEnd | None)

actor _ReplaySender is
  (net.TCPConnectionActor & net.ClientLifecycleEventReceiver)
  let _env: Env
  let _stream_id: String
  let _frames: Array[Array[U8] val]
  let _total: U64
  let _empty: Array[U8] val = []
  var _socket: net.TCPConnection = net.TCPConnection.none()
  embed _inbound: _InboundBuffer = _InboundBuffer
  var _phase: _SenderPhase = _SenderWaitingResume
  var _last_acked: U64 = 0
  var _last_sent: U64 = 0
  var _next_index: USize = 0
  var _discarded: USize = 0
  var _throttled: Bool = false
  var _pump_scheduled: Bool = false
  var _pending: _PendingOutbound = None
  var _unavail_pending: (Array[ByteSeq] val | None) = None
  var _waiting_unavail_accept: Bool = false
  var _unavail_token: (USize | None) = None

  new create(
    env: Env,
    auth: net.TCPConnectAuth,
    host: String,
    port: U16,
    stream_id: String,
    frames: Array[Array[U8] val] iso)
  =>
    _env = env
    _stream_id = stream_id
    let list: Array[Array[U8] val] = consume frames
    _total = list.size().u64()
    _frames = list
    _socket =
      net.TCPConnection.client(auth, host, port.string(), "", this, this)

  fun ref _connection(): net.TCPConnection => _socket

  fun ref _on_connection_failure(reason: net.ConnectionFailureReason) =>
    _fail("connection failed")

  fun ref _on_received(data: Array[U8] iso): net.ReadAction =>
    match \exhaustive\ _phase
    | _SenderFailed | _SenderSendingUnavail => return net.KeepReading
    | _SenderWaitingResume | _SenderStreaming | _SenderEndSent => None
    end
    _inbound.receive(consume data)
    while true do
      let limit =
        match \exhaustive\ _phase
        | _SenderWaitingResume => _SenderWire.resume_limit()
        | _SenderStreaming | _SenderEndSent => _SenderWire.checkpointed_limit()
        | _SenderSendingUnavail | _SenderFailed => break
        end
      match \exhaustive\ _inbound.next(limit)
      | let payload: Array[U8] val =>
        if _phase is _SenderWaitingResume then
          _handle_resume(payload)
        else
          _handle_checkpointed(payload)
        end
      | let err: String =>
        _fail(err)
        return net.KeepReading
      | None => break
      end
    end
    net.KeepReading

  fun ref _handle_resume(payload: Array[U8] val) =>
    match \exhaustive\ _SenderWire.decode_resume(payload)
    | (let pos: U64, let id: String) =>
      if id != _stream_id then
        _fail("stream id mismatch")
        return
      end
      if pos > _total then
        _start_unavailable()
        return
      end
      _phase = _SenderStreaming
      _last_acked = pos
      _last_sent = pos
      _next_index = pos.usize()
      _discard_up_to(pos)
      _schedule_pump()
    | let err: String =>
      _fail(err)
    end

  fun ref _handle_checkpointed(payload: Array[U8] val) =>
    match \exhaustive\ _SenderWire.decode_checkpointed(payload)
    | let pos: U64 =>
      if (pos <= _last_acked) or (pos > _last_sent) then
        _fail("invalid checkpointed position")
        return
      end
      _last_acked = pos
      _discard_up_to(pos)
    | let err: String =>
      _fail(err)
    end

  fun ref _discard_up_to(pos: U64) =>
    let limit = pos.usize().min(_frames.size())
    var i = _discarded
    while i < limit do
      try _frames(i)? = _empty end
      i = i + 1
    end
    if limit > _discarded then _discarded = limit end

  fun ref _start_unavailable() =>
    _phase = _SenderSendingUnavail
    _env.err.print("replay_sender: resume position beyond end of stream")
    _env.exitcode(1)
    _try_send_unavailable(_SenderWire.encode_unavailable(1))

  fun ref _try_send_unavailable(bytes: Array[ByteSeq] val) =>
    _waiting_unavail_accept = true
    match \exhaustive\ _socket.send(bytes)
    | net.SendAccepted => None
    | net.SendErrorNotWriteable =>
      _waiting_unavail_accept = false
      _unavail_pending = bytes
      _throttled = true
    | net.SendErrorNotConnected =>
      _waiting_unavail_accept = false
      _phase = _SenderFailed
      _socket.hard_close()
    end

  fun ref _schedule_pump() =>
    if (not _pump_scheduled) and (not _throttled) and
      (_phase is _SenderStreaming)
    then
      _pump_scheduled = true
      _pump()
    end

  be _pump() =>
    _pump_scheduled = false
    if _throttled or (_phase isnt _SenderStreaming) then return end
    match \exhaustive\ _pending = None
    | let pending: _PendingData =>
      match \exhaustive\ _socket.send(pending.bytes)
      | net.SendAccepted =>
        _last_sent = pending.frame
        _schedule_pump()
      | net.SendErrorNotWriteable =>
        _pending = pending
        _throttled = true
      | net.SendErrorNotConnected =>
        _fail("write failed")
      end
      return
    | let pending: _PendingEnd =>
      match \exhaustive\ _socket.send(pending.bytes)
      | net.SendAccepted =>
        if _phase is _SenderStreaming then _phase = _SenderEndSent end
      | net.SendErrorNotWriteable =>
        _pending = pending
        _throttled = true
      | net.SendErrorNotConnected =>
        _fail("write failed")
      end
      return
    | None => None
    end
    if _next_index < _frames.size() then
      let body =
        try _frames(_next_index)?
        else
          _fail("internal frame index error")
          return
        end
      let frame = (_next_index + 1).u64()
      let bytes =
        try _SenderWire.encode_data(frame, body)?
        else
          _fail("encode failed")
          return
        end
      _next_index = _next_index + 1
      match \exhaustive\ _socket.send(bytes)
      | net.SendAccepted =>
        _last_sent = frame
        _schedule_pump()
      | net.SendErrorNotWriteable =>
        _pending = _PendingData(frame, bytes)
        _throttled = true
      | net.SendErrorNotConnected =>
        _fail("write failed")
      end
    else
      let bytes = _SenderWire.encode_end(_total)
      match \exhaustive\ _socket.send(bytes)
      | net.SendAccepted =>
        if _phase is _SenderStreaming then _phase = _SenderEndSent end
      | net.SendErrorNotWriteable =>
        _pending = _PendingEnd(bytes)
        _throttled = true
      | net.SendErrorNotConnected =>
        _fail("write failed")
      end
    end

  fun ref _on_send_accepted(
    token: net.SendToken,
    data: (ByteSeq | ByteSeqIter))
  =>
    if _waiting_unavail_accept then
      _waiting_unavail_accept = false
      _unavail_token = token.id
    end

  fun ref _on_sent(token: net.SendToken) =>
    match _unavail_token
    | let id: USize if id == token.id =>
      _unavail_token = None
      _socket.close()
    end

  fun ref _on_throttled() =>
    _throttled = true

  fun ref _on_unthrottled() =>
    _throttled = false
    match \exhaustive\ _phase
    | _SenderSendingUnavail =>
      match _unavail_pending = None
      | let bytes: Array[ByteSeq] val => _try_send_unavailable(bytes)
      end
    | _SenderStreaming => _schedule_pump()
    | _SenderWaitingResume | _SenderEndSent | _SenderFailed => None
    end

  fun ref _on_closed() =>
    match \exhaustive\ _phase
    | _SenderFailed | _SenderSendingUnavail => None
    | _SenderWaitingResume => _fail("connection closed before resume")
    | _SenderStreaming => _fail("connection closed before end")
    | _SenderEndSent =>
      if not _inbound.empty() then
        _fail("truncated control frame")
      elseif _last_acked != _total then
        _fail("connection closed before final checkpoint")
      end
    end

  fun ref _fail(reason: String) =>
    if _phase is _SenderFailed then return end
    _phase = _SenderFailed
    _env.err.print("replay_sender: " + reason)
    _env.exitcode(1)
    _socket.hard_close()
