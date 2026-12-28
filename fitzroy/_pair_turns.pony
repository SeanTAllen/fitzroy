use net = "net"
use time = "time"

// One worker has the turn. It may send heartbeats until it offers the
// message that passes the turn to its peer.
class _PairTurns[C: Any val, M: Any val] is (_Peer[M] & _Sender)
  embed link: _Link[C, M]
  let _codec: _LinkCodec[C, M]
  let _port: _PairTurnPort
  var _phase: _PairTurnPhase[M] = _PairStarting
  var _event: (_PairEvent[M] | None) = None
  var _rejection: (String | None) = None
  var _inside: Bool = false
  var _refresh: Bool = false

  new create(
    port: _PairTurnPort,
    watch: _Watch,
    codec: _LinkCodec[C, M])
  =>
    _port = port
    _codec = codec
    link = _Link[C, M](codec, watch)

  fun ref begin_local() =>
    if _phase isnt _PairStarting then
      fail("peer / duplicate start")
      return
    end
    _local()

  fun ref await_peer() =>
    if _phase isnt _PairStarting then
      fail("peer / duplicate start")
      return
    end
    _remote()

  fun ref _local() =>
    _phase = _PairLocal
    link.wait.start(link, 10)

  fun ref _remote() =>
    _phase = _PairRemote
    link.wait.start(link, 30)

  // Take the event before returning from the outer callback. In particular,
  // a read containing CONFIRM can be followed immediately by EOF.
  fun ref take(): (_PairEvent[M] | None) =>
    if _inside then return None end
    _event = None

  fun ref control(signal: C) =>
    if link.stopped then return end
    try
      match signal
      | let _: _CoordBusy | let _: _CoordConfirm | let _: _CoordReject =>
        error
      end
      _offer(_codec.encode(signal)?, _PairWriting)
    else fail("peer / invalid control")
    end

  fun ref offer(chunks: Array[ByteSeq] val) =>
    _offer(chunks, _PairWriting)

  fun ref terminal(signal: C) =>
    if link.stopped then return end
    try
      signal as _CoordConfirm
      _offer(_codec.encode(signal)?, _PairTerminal)
    else fail("peer / invalid terminal")
    end

  fun ref reject(reason: String) =>
    if not can_reject() then
      fail("peer / unexpected rejection")
      return
    end
    try
      let wire = _CoordSignals.wire_reject_reason(reason)?
      _rejection = reason
      _offer(_PairWire.encode(_CoordReject(wire))?, _PairTerminal)
    else fail("peer / invalid rejection")
    end

  // An early rejection can cancel receiver work before the socket closes.
  fun rejection(): (String | None) =>
    if not _inside then _rejection end

  fun can_reject(): Bool =>
    (_event is None) and
      ((_phase is _PairLocal) or (_phase is _PairHeartbeat))

  fun ref _offer(chunks: Array[ByteSeq] val, next: _PairWrite) =>
    if (not can_reject()) or (chunks.size() == 0) then
      fail("peer / unexpected write")
      return
    end
    link.wait.cancel(link)
    if _phase is _PairLocal then
      _write(chunks, next)
    elseif link.refused() then
      _phase = next
      try link.output.replace(chunks)? else fail("peer / write failed") end
    else
      _phase = _PairQueued(chunks, next)
    end

  fun ref _write(
    chunks: Array[ByteSeq] val,
    phase: (_PairWrite | _PairHeartbeat))
  =>
    _phase = phase
    if not link.output.offer(chunks, this) then fail("peer / write failed") end

  fun ref send(data: Array[ByteSeq] val): net.SendResult =>
    let prior = _inside = true
    let result = _port.socket().send(data)
    _inside = prior
    result

  fun ref arm(): Bool => link.arm()
  fun ref cancel() => link.cancel()

  fun ref accepted(id: USize) =>
    if not link.stopped then link.output.accepted(id) end

  fun ref writable() =>
    if (not link.stopped) and (not link.output.flush(this)) then
      fail("peer / write failed")
    end

  fun ref sent_id(id: USize) => link.sent_id(id, this)

  fun ref sent() =>
    match _phase
    | _PairHeartbeat => _local()
    | let queued: _PairQueued =>
      // Only a heartbeat can have a successor. An inline completion of
      // this send cannot dispatch another write.
      _write(queued.chunks, queued.next)
    | _PairWriting => _remote()
    | let early: _PairIncoming[M] => _deliver(early)
    | _PairTerminal => _close()
    else fail("peer / unexpected completion")
    end

  fun readable(): Bool =>
    (_phase is _PairRemote) or
      ((_phase is _PairWriting) and (not link.refused()))

  fun defer_drain(): Bool => false

  fun ref receive(data: Array[U8] iso): net.ReadAction =>
    _refresh = false
    let action = link.receive(consume data, this)
    if _refresh and (_phase is _PairRemote) then _remote() end
    action

  fun ref received(message: M, bytes: _Bytes) ? =>
    match message
    | let b: _CoordBusy =>
      if not _port.valid(b) then error end
      _refresh = true
      return
    | let r: _CoordReject => _rejection = r.reason
    end
    let incoming = _PairIncoming[M](message, bytes)
    if _phase is _PairWriting then _phase = incoming
    else _deliver(incoming)
    end

  fun ref _deliver(incoming: _PairIncoming[M]) =>
    match incoming.message
    | let _: _CoordReject =>
      _close()
      return
    | let _: _CoordConfirm =>
      link.wait.cancel(link)
      _phase = _PairConfirming
    else _local()
    end
    _event = incoming

  fun ref expired(timer: time.Timer tag, fired: Bool) =>
    if not link.timeout(timer, fired, this) then return end
    match _phase
    | _PairLocal =>
      try
        _write(_PairWire.encode(_port.heartbeat())?, _PairHeartbeat)
      else fail("peer / invalid heartbeat")
      end
    | _PairRemote => fail("peer / reply deadline exceeded")
    | _PairClosing => fail("peer / close deadline exceeded")
    else fail("peer / unexpected timer")
    end

  fun ref finish() =>
    if (_phase is _PairConfirming) and (_event is None) then _close()
    else fail("peer / unexpected finish")
    end

  fun ref _close() =>
    _phase = _PairClosing
    link.wait.start(link, 30)
    let prior = _inside = true
    _port.socket().close()
    _inside = prior

  fun ref closed() =>
    if link.stopped then return end
    let closing = _phase is _PairClosing
    _phase = _PairStopped
    if link.finish() and closing then _event = _result(_PairClosed)
    else _event = _result("peer / connection lost")
    end

  fun _result(result: (_PairClosed | String)): (_PairClosed | String) =>
    match _rejection
    | let reason: String => reason
    else result
    end

  fun ref fail(reason: String) =>
    if link.stopped then return end
    _phase = _PairStopped
    _event = _result(reason)
    link.finish()
    let prior = _inside = true
    _port.socket().hard_close()
    _inside = prior
