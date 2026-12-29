use m = "msgpack"
use net = "net"
use time = "time"

class iso _Alarm is time.TimerNotify
  let _owner: _Watch

  new iso create(owner: _Watch) => _owner = owner

  fun ref apply(timer: time.Timer, count: U64): Bool =>
    _owner.expired(timer, true)
    false

  fun ref cancel(timer: time.Timer) => _owner.expired(timer, false)

// Write, partial frame and protocol deadlines can overlap. A cancellation
// or expiry can arrive after a new timer takes over the same slot.
class _Clock
  var current: (time.Timer tag | None) = None

  fun active(): Bool => current isnt None

  fun ref start(host: _TimerHost, seconds: U64): time.Timer tag =>
    start_ns(host, time.Nanos.from_seconds(seconds))

  fun ref start_ns(host: _TimerHost, nanos: U64): time.Timer tag =>
    cancel(host)
    let next = time.Timer(_Alarm(host.owner()), nanos)
    current = next
    let token: time.Timer tag = next
    host.timers()(consume next)
    token

  fun ref cancel(host: _TimerHost) =>
    match current = None
    | let timer: time.Timer tag => host.timers().cancel(timer)
    end

  fun ref take(timer: time.Timer tag): Bool =>
    if current isnt timer then return false end
    current = None
    true

class _Link[C: Any val, M: Any val] is (_Sender & _TimerHost)
  let _codec: _LinkCodec[C, M]
  let _owner: _Watch
  let _timers: time.Timers = time.Timers
  var socket: net.TCPConnection = net.TCPConnection.none()
  embed wait: _Clock = _Clock
  embed partial: _Clock = _Clock
  embed write_timer: _Clock = _Clock
  embed _frames: _Frames
  embed _reader: m.ZeroCopyReader = m.ZeroCopyReader
  embed output: _Send = _Send
  var stopped: Bool = false

  new create(codec': _LinkCodec[C, M], owner': _Watch) =>
    _codec = codec'
    _owner = owner'
    _frames = _Frames(codec'.limit())

  fun owner(): _Watch => _owner
  fun timers(): time.Timers => _timers

  fun idle(): Bool => output.idle()
  fun refused(): Bool => output.refused()

  fun ref signal(control: C) ? =>
    offer(_codec.encode(control)?)?

  fun ref replace_heartbeat(control: C) ? =>
    output.replace(_codec.encode(control)?)?

  fun ref offer(chunks: Array[ByteSeq] val) ? =>
    if stopped or (not output.idle()) then error end
    if not output.offer(chunks, this) then error end

  fun ref send(data: Array[ByteSeq] val): net.SendResult => socket.send(data)

  fun ref arm(): Bool =>
    write_timer.start(this, 30)
    true

  fun ref cancel() => write_timer.cancel(this)

  fun ref accepted(token: net.SendToken) => output.accepted(token.id)

  fun ref sent(token: net.SendToken, peer: _Peer[M]) =>
    sent_id(token.id, peer)

  fun ref sent_id(id: USize, peer: _Peer[M]) =>
    if (not stopped) and output.sent(id, this) then
      peer.sent()
      if (not stopped) and (not _frames.empty()) then
        _drain(peer)
      end
    end

  fun ref flush(peer: _Peer[M]) =>
    if (not stopped) and (not output.flush(this)) then
      peer.fail("peer / write failed")
    end

  fun ref receive(data: Array[U8] iso, peer: _Peer[M]): net.ReadAction =>
    if stopped then return net.KeepReading end
    _frames.receive(consume data)
    _drain(peer)
    net.KeepReading

  fun ref _drain(peer: _Peer[M]) =>
    while (not stopped) and (not _frames.empty()) do
      if refused() then
        peer.fail("peer / unexpected message")
        break
      end
      if not peer.readable() then
        if peer.defer_drain() then
          if _frames.buffered() > (_codec.limit() + 4) then
            peer.fail("peer / invalid frame")
          end
          break
        end
        peer.fail("peer / unexpected message")
        break
      end
      match \exhaustive\ _frames.next()
      | let bytes: _Bytes =>
        partial.cancel(this)
        try
          let message = _codec.decode(bytes, _reader)?
          // Unless the codec allows pipelining after this message, any trailing
          // bytes (even a partial header) predate a reply.
          if (not _frames.empty()) and (not _codec.allow_pipelined(message))
          then
            error
          end
          peer.received(message, bytes)?
        else
          peer.fail("peer / unexpected message")
          break
        end
      | None =>
        if (not _frames.empty()) and (not partial.active()) then
          partial.start(this, 30)
        end
        break
      | _Oversized | _InvalidHeader =>
        peer.fail("peer / invalid frame")
        break
      end
    end

  fun ref timeout(timer: time.Timer tag, fired: Bool, peer: _Peer[M]): Bool =>
    if stopped then return false end
    let reason =
      if write_timer.take(timer) then "peer / write deadline exceeded"
      elseif partial.take(timer) then "peer / frame deadline exceeded"
      elseif wait.take(timer) then
        if fired then return true end
        "peer / timer failed"
      else return false
      end
    peer.fail(if fired then reason else "peer / timer failed" end)
    false

  fun ref finish(): Bool =>
    if stopped then return false end
    stopped = true
    _timers.dispose()
    output.close() and _frames.empty()

  fun ref abort() =>
    if stopped then return end
    finish()
    socket.hard_close()
