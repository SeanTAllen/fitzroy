use net = "net"
use time = "time"

actor \nodoc\ _TestServicePeer is
  (net.TCPConnectionActor & net.ClientLifecycleEventReceiver & _Peer[_Bytes])
  let _env: Env
  let _script: _TestPeerScript
  embed _link: _ReceiverLink
  embed _gate: _TestPeerGate = _TestPeerGate
  var _index: USize = 0
  var _complete: Bool = false

  new create(env: Env, port: U16, script: _TestPeerScript iso) =>
    _env = env
    _script = consume script
    _link = _ReceiverLink(_ReceiverBody, this)
    let auth = net.TCPConnectAuth(env.root)
    _link.socket =
      net.TCPConnection.client(auth, "127.0.0.1", port.string(), "", this, this)

  fun ref _connection(): net.TCPConnection => _link.socket

  fun ref _on_connection_failure(reason: net.ConnectionFailureReason) =>
    fail("connect failed")

  fun ref _on_connected() =>
    if _script.steps.size() == 0 then
      _complete = true
      _link.socket.close()
    else _next()
    end

  be _next() =>
    if _link.stopped then return end
    try
      let step = _script.steps(_index)?
      _gate.begin(step)?
      _link.offer(step.request)?
    else fail("request failed")
    end

  fun ref _on_received(data: Array[U8] iso): net.ReadAction =>
    _link.receive(consume data, this)

  fun ref _on_send_accepted(
    token: net.SendToken,
    data: (ByteSeq | ByteSeqIter))
  =>
    _link.accepted(token)

  fun ref _on_sent(token: net.SendToken) => _link.sent(token, this)
  fun ref _on_unthrottled() => _link.flush(this)

  fun readable(): Bool => _gate.readable()
  fun defer_drain(): Bool => false

  fun ref received(message: _Bytes, bytes: _Bytes) ? =>
    _advance(_gate.reply(message)?)?

  fun ref sent() =>
    try _advance(_gate.sent()?)?
    else fail("send completion failed")
    end

  fun ref _advance(done: (_TestPeerStep | None)) ? =>
    match done
    | let step: _TestPeerStep =>
      _script.verify(step.check)?
      _index = _index + 1
      if _index < _script.steps.size() then
        _next()
        return
      end
      // A terminal rejection and EOF can arrive in one read loop.
      _complete = true
      if _script.mode == "cancel" then
        _env.out.print("state")
        _env.out.flush()
      else _link.socket.close()
      end
    end

  be expired(timer: time.Timer tag, fired: Bool) =>
    if _link.timeout(timer, fired, this) then fail("expired") end

  fun ref _on_closed() =>
    if _link.stopped then return end
    if _link.finish() and _complete then _env.out.print("checked")
    else _failed("unexpected close")
    end

  fun ref fail(reason: String) =>
    if _link.stopped then return end
    _link.abort()
    _failed(reason)

  fun _failed(reason: String) =>
    _env.err.print(_script.mode + " step " + _index.string() + " " + reason)
    _env.exitcode(1)
