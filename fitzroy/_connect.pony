use net = "net"
use time = "time"

actor _Connect is
  (net.TCPConnectionActor & net.ClientLifecycleEventReceiver & _Writer
    & _Peer[_Message])
  let _run: _Run
  embed _link: _Link[_Control, _Message]
  embed _requests: _Requests
  var _source: (_Written | None) = None
  var _boundary: (_Source | None) = None

  new create(run: _Run, auth: net.TCPConnectAuth, job: _PlainJob, port: U16) =>
    _run = run
    _requests = _Requests(_Signals._merged(job), _Signals.expanding(job))
    _link = _Link[_Control, _Message](_V1LinkCodec(job), this)
    _link.socket =
      net.TCPConnection.client(auth, "127.0.0.1", port.string(), "", this, this)

  fun ref _connection(): net.TCPConnection => _link.socket

  fun ref _on_connection_failure(reason: net.ConnectionFailureReason) =>
    fail("peer / connection failed")

  fun ref _on_received(data: Array[U8] iso): net.ReadAction =>
    _link.receive(consume data, this)

  fun ref _on_send_accepted(
    token: net.SendToken,
    data: (ByteSeq | ByteSeqIter))
  =>
    _link.accepted(token)

  fun ref _on_sent(token: net.SendToken) => _link.sent(token, this)
  fun ref _on_unthrottled() => _link.flush(this)

  fun readable(): Bool => _requests.readable()
  fun defer_drain(): Bool => false

  fun ref received(message: _Message, bytes: _Bytes) ? =>
    _apply(_requests.received(message)?)?

  fun ref sent() =>
    try _apply(_requests.sent()?)?
    else fail("peer / unexpected completion")
    end

  fun ref _apply(action: _RequestAction) ? =>
    match \exhaustive\ action
    | _Mismatch => fail("peer / job mismatch")
    | _Hello => _link.signal(_Hello)?
    | _OpenInput => _run.connected()
    | _Started => _run.started()
    | _Silence =>
      if _link.idle() then _link.wait.start(_link, 30) end
    | _Release =>
      _link.wait.cancel(_link)
      match _source = None
      | let source: _Written => source.written()
      else _Unreachable()
      end
    | _AdvanceFrame =>
      _link.wait.cancel(_link)
      match _boundary = None
      | let origin: _Source => origin.boundary_sent()
      else _Unreachable()
      end
    | _WaitDrain =>
      // Allow 30 seconds each for sink drain and the listener's reply.
      _link.wait.start(_link, 60)
    | _Confirm =>
      _link.wait.cancel(_link)
      _confirm()
    | _ClosePeer =>
      _link.wait.start(_link, 30)
      _link.socket.close()
    | None => None
    end

  be input_ready() =>
    if _link.stopped then return end
    try
      _requests.ready()?
      _link.signal(_Started)?
    else fail("peer / write failed")
    end

  be write(output: Array[ByteSeq] val, source: _Written) =>
    if _link.stopped then return end
    try
      _requests.write()?
      _source = source
      _link.offer(output)?
    else fail("peer / write failed")
    end

  be boundary(frame: U64, done: Bool, origin: _Source) =>
    if _link.stopped then return end
    try
      _requests.boundary(frame, done)?
      _boundary = origin
      let kind = if done then _FrameEnd else _FrameProgress end
      _link.signal((kind, _requests.sequence, frame))?
    else fail("peer / frame boundary failed")
    end

  be drain(count: U64) =>
    if _link.stopped then return end
    try
      _requests.drain(count)?
      _link.signal((_End, _requests.sequence, count))?
    else fail("peer / write failed")
    end

  be _confirm() =>
    if _link.stopped then return end
    try _link.signal((_Confirm, _requests.sequence, _requests.count))?
    else fail("peer / write failed")
    end

  be expired(timer: time.Timer tag, fired: Bool) =>
    if _link.timeout(timer, fired, this) then
      fail("peer / deadline exceeded")
    end

  fun ref _on_closed() =>
    if _link.stopped then return end
    if _link.finish() and _requests.confirmed() then _run.drained()
    else _run.failed("peer / connection lost")
    end

  fun ref fail(reason: String) =>
    if _link.stopped then return end
    _link.abort()
    _run.failed(reason)

  be dispose() => _link.abort()
