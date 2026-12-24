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

  fun ref start(link: _Link, seconds: U64): time.Timer tag =>
    cancel(link)
    let next = time.Timer(_Alarm(link.owner), time.Nanos.from_seconds(seconds))
    current = next
    let token: time.Timer tag = next
    link.timers(consume next)
    token

  fun ref cancel(link: _Link) =>
    match current = None
    | let timer: time.Timer tag => link.timers.cancel(timer)
    end

  fun ref take(timer: time.Timer tag): Bool =>
    if current isnt timer then return false end
    current = None
    true

class _Link is _Sender
  let job: _Job
  let owner: _Watch
  let timers: time.Timers = time.Timers
  var socket: net.TCPConnection = net.TCPConnection.none()
  embed wait: _Clock = _Clock
  embed partial: _Clock = _Clock
  embed write_timer: _Clock = _Clock
  embed _frames: _Frames = _Frames(_Wire.limit())
  embed output: _Send = _Send
  var stopped: Bool = false

  new create(job': _Job, owner': _Watch) =>
    job = job'
    owner = owner'

  fun idle(): Bool => output.idle()
  fun refused(): Bool => output.refused()

  fun ref signal(control: _Control) ? =>
    offer(_Signals.encode(control, job)?)?

  fun ref replace_heartbeat(sequence: U64) ? =>
    output.replace(_Signals.encode((_Credit, sequence), job)?)?

  fun ref offer(chunks: Array[ByteSeq] val) ? =>
    if stopped or (not output.idle()) then error end
    if not output.offer(chunks, this) then error end

  fun ref send(data: Array[ByteSeq] val): net.SendResult => socket.send(data)

  fun ref arm(): Bool =>
    write_timer.start(this, 30)
    true

  fun ref cancel() => write_timer.cancel(this)

  fun ref accepted(token: net.SendToken) => output.accepted(token.id)

  fun ref sent(token: net.SendToken, peer: _Peer) =>
    if (not stopped) and output.sent(token.id, this) then peer.sent() end

  fun ref flush(peer: _Peer) =>
    if (not stopped) and (not output.flush(this)) then
      peer.fail("peer / write failed")
    end

  fun ref receive(data: Array[U8] iso, peer: _Peer): net.ReadAction =>
    _frames.receive(consume data)
    while (not stopped) and (not _frames.empty()) do
      if refused() or (not peer.readable()) then
        peer.fail("peer / unexpected message")
        break
      end
      match \exhaustive\ _frames.next()
      | let bytes: _Bytes =>
        partial.cancel(this)
        try
          let message = _Signals.decode(bytes, job)?
          // Only these messages allow another frame without a reply.
          // A partial header already in this read predates our response.
          if not _frames.empty() then
            match message
            | _Started | (_Busy, _) => None
            else error
            end
          end
          peer.received(message, bytes)?
        else peer.fail("peer / unexpected message")
        end
      | None =>
        if (not _frames.empty()) and (not partial.active()) then
          partial.start(this, 30)
        end
        break
      | _Oversized | _InvalidHeader => peer.fail("peer / invalid frame")
      end
    end
    net.KeepReading

  fun ref timeout(timer: time.Timer tag, fired: Bool, peer: _Peer): Bool =>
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
    timers.dispose()
    output.close() and _frames.empty()

  fun ref abort() =>
    if stopped then return end
    finish()
    socket.hard_close()
