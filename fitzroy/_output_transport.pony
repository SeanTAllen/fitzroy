use net = "net"
use time = "time"

primitive _OutputExchanging
primitive _OutputClosing

type _OutputTransportPhase is
  ( _WorkerDecision | _OutputExchanging | _OutputTurn
  | _OutputClosing | _LedgerClosed )

class _OutputTransport is (_Peer[_Bytes] & _Sender)
  embed link: _ReceiverLink
  embed _session: _OutputSession
  let _port: _OutputPort
  var _phase: _OutputTransportPhase

  new create(
    port: _OutputPort,
    watch: _Watch,
    wire: _ReceiverWire,
    decision: _WorkerDecision)
  =>
    _port = port
    link = _ReceiverLink(_OutputBody, watch)
    _session = _OutputSession(wire)
    _phase = decision

  fun ref connected() =>
    if link.stopped then return end
    match _phase
    | let d: _WorkerDecision =>
      _phase = _OutputExchanging
      _dispatch(_session.start(d))
    else fail("output / duplicate connection")
    end

  fun ref record(turn: _OutputTurn, frame: U64, chunks: Array[ByteSeq] val) =>
    if _take(turn) then _dispatch(_session.record(frame, chunks)) end

  fun ref prepare(turn: _OutputTurn, cp: U64, position: U64) =>
    if _take(turn) then _dispatch(_session.prepare(cp, position)) end

  fun ref commit(turn: _OutputTurn, decision: _LiveCommit) =>
    if _take(turn) then _dispatch(_session.commit(decision)) end

  fun ref finish(turn: _OutputTurn, position: U64) =>
    if _take(turn) then _dispatch(_session.finish(position)) end

  fun ref _take(turn: _OutputTurn): Bool =>
    if link.stopped then return false end
    if _phase isnt turn then
      fail("output / unexpected turn")
      return false
    end
    _phase = _OutputExchanging
    true

  fun ref _dispatch(action: _OutputAction) =>
    match \exhaustive\ action
    | let offer: _OutputOffer =>
      // If STATE or DRAINED arrives before sent(), the next write can
      // complete inside that callback. The client then waits for READY
      // or closes the link.
      if (not link.idle()) or (not link.output.offer(offer.chunks, this)) then
        fail("output / write failed")
      end
    | let event: _OutputProgress =>
      let turn = _OutputTurn(event)
      _phase = turn
      _port.progress(turn)
    | _OutputClose =>
      _phase = _OutputClosing
      link.wait.start(link, _OutputDeadline.close())
      _port.socket().close()
    | let err: _OutputFailure => _abort(err)
    | _LedgerClosed => fail("output / session closed")
    | None => None
    end

  fun readable(): Bool => _session.readable()
  fun defer_drain(): Bool => false

  fun ref receive(data: Array[U8] iso): net.ReadAction =>
    link.receive(consume data, this)

  fun ref received(message: _Bytes, bytes: _Bytes) =>
    link.wait.cancel(link)
    _dispatch(_session.reply(message))

  fun ref send(data: Array[ByteSeq] val): net.SendResult =>
    _port.socket().send(data)

  fun ref arm(): Bool => link.arm()
  fun ref cancel() => link.cancel()

  fun ref accepted(id: USize) =>
    if not link.stopped then link.output.accepted(id) end

  fun ref writable() =>
    if (not link.stopped) and (not link.output.flush(this)) then
      fail("output / write failed")
    end

  fun ref sent_id(id: USize) => link.sent_id(id, this)

  fun ref sent() =>
    match \exhaustive\ _session.sent()
    | None => link.wait.start(link, _OutputDeadline.reply())
    | let action: _OutputAction => _dispatch(action)
    end

  fun ref expired(timer: time.Timer tag, fired: Bool) =>
    if link.timeout(timer, fired, this) then
      if _phase is _OutputClosing then fail("output / close deadline exceeded")
      else fail("output / reply deadline exceeded")
      end
    end

  fun ref connection_failed(reason: net.ConnectionFailureReason) =>
    if link.stopped then return end
    _retire()
    _port.finished(reason)

  fun ref closed() =>
    if link.stopped then return end
    let closing = _phase is _OutputClosing
    if _retire() and closing then _port.finished(_OutputFinished)
    else _port.finished("output / connection lost")
    end

  fun ref fail(reason: String) => _abort(reason)
  fun ref dispose() => _abort(_OutputCancelled)

  fun ref _abort(result: (_OutputFailure | _OutputCancelled | String)) =>
    if link.stopped then return end
    // A hard close can report failure or closure synchronously. Before
    // initialization it can also return without either callback.
    _retire()
    _port.socket().hard_close()
    _port.finished(result)

  fun ref _retire(): Bool =>
    _phase = _LedgerClosed
    _session.dispose()
    link.finish()
