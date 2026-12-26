use net = "net"
use time = "time"

class _ReceiverTransport is (_Peer[_Bytes] & _Sender)
  embed link: _ReceiverLink
  embed _session: _ReceiverSession
  let _port: _ReceiverPort
  var _phase: _TransportPhase = _AwaitConnection

  new create(
    port: _ReceiverPort,
    watch: _Watch,
    verified: _VerifiedLedger,
    quota: U64)
  =>
    _port = port
    link = _ReceiverLink(_ReceiverBody, watch)
    _session = _ReceiverSession(verified, quota)

  fun ref started() =>
    if link.stopped then return end
    if _phase isnt _AwaitConnection then
      fail("receiver / duplicate start")
      return
    end
    _phase = _AwaitGreeting
    _wait()

  fun ref receive(data: Array[U8] iso): net.ReadAction =>
    if link.stopped then return net.KeepReading end
    link.receive(consume data, this)
    // A single request can synchronously publish a checkpoint.
    net.YieldReading

  fun readable(): Bool =>
    match _phase
    | _AwaitGreeting | let _: _ReceiverWait => link.idle()
    else false
    end

  fun defer_drain(): Bool =>
    match _phase
    | let _: _ReceiverWait => (not link.idle()) and (not link.refused())
    else false
    end

  fun ref received(message: _Bytes, bytes: _Bytes) =>
    link.wait.cancel(link)
    match \exhaustive\ _session.request(message)
    | let reply: _ReceiverOffer =>
      // Both acceptance and completion can run inside send().
      _phase = reply.after
      _offer(reply.chunks)
    | let failure: _ReceiverFailure =>
      _phase = failure
      match \exhaustive\ failure.rejection
      | let chunks: Array[ByteSeq] val => _offer(chunks)
      | None => fail(failure.detail)
      end
    | _ReceiverConfirmed =>
      _phase = _ReceiverConfirmed
      _close()
    | _LedgerClosed => fail("receiver / session closed")
    end

  fun ref _offer(chunks: Array[ByteSeq] val) =>
    if link.stopped then return end
    if (not link.idle()) or (not link.output.offer(chunks, this)) then
      fail("receiver / write failed")
    end

  fun ref send(data: Array[ByteSeq] val): net.SendResult =>
    _port.socket().send(data)

  fun ref arm(): Bool => link.arm()
  fun ref cancel() => link.cancel()

  fun ref writable() =>
    if (not link.stopped) and (not link.output.flush(this)) then
      fail("receiver / write failed")
    end

  fun ref accepted(id: USize) =>
    if not link.stopped then link.output.accepted(id) end

  fun ref sent_id(id: USize) => link.sent_id(id, this)

  fun ref sent() =>
    match _phase
    | let _: _ReceiverFailure => _close()
    else _wait()
    end

  fun ref _wait() =>
    match _ReceiverDeadline(_phase)
    | let seconds: U64 => link.wait.start(link, seconds)
    end

  fun ref expired(timer: time.Timer tag, fired: Bool) =>
    if link.timeout(timer, fired, this) then
      fail("receiver / deadline exceeded")
    end

  fun ref _close() =>
    _wait()
    _port.socket().close()

  fun ref closed() =>
    if link.stopped then return end
    let clean = link.finish()
    _session.dispose()
    if (_phase is _ReceiverConfirmed) and clean then
      _port.finished(_ReceiverConfirmed)
    else
      _port.finished(_failure("receiver / connection lost"))
    end

  fun ref dispose() => fail("receiver / cancelled")

  fun ref fail(reason: String) =>
    if link.stopped then return end
    link.finish()
    _session.dispose()
    _port.socket().hard_close()
    _port.finished(_failure(reason))

  fun _failure(reason: String): (_ReceiverFailure | String) =>
    match _phase
    | let original: _ReceiverFailure => original
    else reason
    end
