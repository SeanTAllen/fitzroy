use net = "net"

class \nodoc\ val _LiveCuts
  let grow: U64
  let every: U64
  let shrink: U64

  new val create(grow': U64, every': U64, shrink': U64) ? =>
    grow = grow'
    every = every'
    shrink = shrink'
    if (grow == 0) or (every == 0) or (every > 4096) or (grow >= shrink) then
      error
    end

  fun next(pos: U64): U64 =>
    let target = pos + every.min(U64.max_value() - pos)
    if pos < grow then target.min(grow)
    elseif pos < shrink then target.min(shrink)
    else target
    end

actor \nodoc\ _LiveListen is net.TCPListenerActor
  let _env: Env
  let _owner: _LiveOwner
  let _cuts: _LiveCuts
  let _pos: U64
  var _socket: net.TCPListener = net.TCPListener.none()
  var _accepted: Bool = false

  new create(env: Env, owner: _LiveOwner, cuts: _LiveCuts, pos: U64) =>
    _env = env
    _owner = owner
    _cuts = cuts
    _pos = pos
    _socket =
      net.TCPListener(net.TCPListenAuth(env.root), "127.0.0.1", "0", this)

  fun ref _listener(): net.TCPListener => _socket

  fun ref _on_listening() =>
    _env.out.print("listening " + _socket.local_address().port().string())
    _env.out.flush()

  fun ref _on_listen_failure() => _owner.failed("listen")

  fun ref _on_accept(fd: U32): _LiveStream ? =>
    if _accepted then error end
    _accepted = true
    let stream =
      _LiveStream(_owner, net.TCPServerAuth(_env.root), fd, _cuts, _pos)
    _socket.close()
    stream

  be stop() => _socket.close()

actor \nodoc\ _LiveStream is
  (net.TCPConnectionActor & net.ServerLifecycleEventReceiver & _Sender)
  let _owner: _LiveOwner
  let _cuts: _LiveCuts
  var _socket: net.TCPConnection = net.TCPConnection.none()
  var _position: U64
  var _next: U64
  embed _frames: _Frames = _Frames(_ReplayWire.limit())
  embed _send: _Send = _Send
  embed _deadline: _Deadline = _Deadline
  var _batch: Array[_Bytes] iso = recover iso Array[_Bytes] end
  var _draining: Bool = true
  var _ending: Bool = false
  var _closed: Bool = false

  new create(
    owner: _LiveOwner,
    auth: net.TCPServerAuth,
    fd: U32,
    cuts: _LiveCuts,
    pos: U64)
  =>
    _owner = owner
    _cuts = cuts
    _position = pos
    _next = cuts.next(pos)
    _socket = net.TCPConnection.server(auth, fd, this, this)

  fun ref _connection(): net.TCPConnection => _socket

  fun ref _on_start_failure(reason: net.StartFailureReason) =>
    _owner.failed("start")

  fun ref _on_started() =>
    _owner.attach(this)
    _socket.mute()
    try
      if not _send.offer(_ReplayWire.encode_resume(_position, "s")?, this) then
        error
      end
    else _fail()
    end

  fun ref _on_received(data: Array[U8] iso): net.ReadAction =>
    _frames.receive(consume data)
    if _ending then _fail()
    elseif not _draining then _pump(false)
    end
    net.KeepReading

  fun ref _pump(muted: Bool) =>
    if _closed then return end
    try
      while true do
        match _frames.next()
        | let msg: _Bytes =>
          match _ReplayWire.decode_inbound(msg)
          | let frame: _ReplayData =>
            if (frame.frame != (_position +? 1)) or
              (frame.body.size() < 9) or (frame.body.size() > 264)
            then
              error
            end
            let detached: _Bytes = frame.body.clone()
            _batch.push(detached)
            _position = frame.frame
            if _position == _next then break end
          | let last: _ReplayEnd =>
            if (last.last_frame != _position) or (not _frames.empty()) then
              error
            end
            _ending = true
            break
          else error
          end
        | None =>
          if muted then _socket.unmute() end
          return
        else error
        end
      end
      if not muted then _socket.mute() end
      _draining = true
      let bodies: Array[_Bytes] val = _batch = recover iso Array[_Bytes] end
      _owner.batch(this, _position, bodies, _ending)
    else _fail()
    end

  be saved(pos: U64, fresh: Bool) =>
    if _closed then return end
    if (pos != _position) or (not _draining) or (not _send.idle()) then
      _fail()
    elseif fresh then
      if not _send.offer(_ReplayWire.encode_checkpointed(pos), this) then
        _fail()
      end
    elseif _ending then _finish()
    else _fail()
    end

  fun ref send(data: Array[ByteSeq] val): net.SendResult => _socket.send(data)
  fun ref arm(): Bool => _deadline.arm(_socket)
  fun ref cancel() => _deadline.cancel(_socket)

  fun ref _on_send_accepted(
    token: net.SendToken,
    data: (ByteSeq | ByteSeqIter))
  =>
    _send.accepted(token.id)

  fun ref _on_sent(token: net.SendToken) =>
    if _send.sent(token.id, this) then _advance() end

  be _advance() =>
    if _closed then return end
    if _ending then
      _finish()
      return
    end
    _draining = false
    _next = _cuts.next(_position)
    _pump(true)

  fun ref _finish() =>
    if not _deadline.arm(_socket) then
      _fail()
      return
    end
    _socket.unmute()
    _socket.close()

  fun ref _on_unthrottled() =>
    if not _send.flush(this) then _fail() end

  fun ref _on_timer(token: net.TimerToken) =>
    if _deadline.fired(token) then _fail() end

  fun ref _on_timer_failure() => _fail()

  fun ref _on_closed() =>
    if not _closed then
      _closed = true
      _owner.closed(_ending and _send.idle() and _frames.empty())
    end

  fun ref _fail() =>
    if not _closed then
      _closed = true
      _owner.failed("wire")
      _socket.hard_close()
    end

  be abort() => _fail()
