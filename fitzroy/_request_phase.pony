// A response and local write completion can arrive in either order.
class _Exchange
  var _written: Bool = false
  var _answered: Bool = false

  fun answered(): Bool => _answered

  fun ref sent(): Bool =>
    _written = true
    _complete()

  fun ref answer(): Bool ? =>
    if _answered then error end
    _answered = true
    _complete()

  fun ref _complete(): Bool =>
    if not (_written and _answered) then return false end
    _written = false
    _answered = false
    true

primitive _OpenInput
primitive _AdvanceFrame
primitive _Release
primitive _Silence
primitive _WaitDrain
primitive _ClosePeer

type _RequestAction is
  ( _Hello | _Mismatch | _OpenInput | _Started | _Release | _Silence
    | _WaitDrain | _Confirm | _ClosePeer | _AdvanceFrame | None )

class _Requests
  let merged: Bool
  var phase: _RequestPhase = _WaitHello
  embed exchange: _Exchange = _Exchange
  var sequence: U64 = 0
  var count: U64 = 0
  let expanding: Bool
  var frame: U64 = 0

  new create(merged': Bool = false, expanding': Bool = false) =>
    merged = merged'
    expanding = expanding'

  fun confirmed(): Bool => phase.confirmed()
  fun readable(): Bool => phase.readable() and (not exchange.answered())

  fun ref received(message: _Message): _RequestAction ? =>
    phase.received(this, message)?

  fun ref sent(): _RequestAction ? => phase.sent(this)?

  fun ref ready() ? => phase.ready(this)?

  fun ref write() ? => phase.write(this)?

  fun ref boundary(frame': U64, done: Bool) ? =>
    phase.boundary(this, frame', done)?

  fun ref drain(frames: U64) ? => phase.drain(this, frames)?

trait val _NoBoundary
  fun boundary(q: _Requests, frame: U64, done: Bool) ? => error

trait val _ExpectReply is _NoBoundary
  fun confirmed(): Bool => false
  fun readable(): Bool => true
  fun ready(q: _Requests) ? => error
  fun write(q: _Requests) ? => error
  fun drain(q: _Requests, frames: U64) ? => error

trait val _NoReply
  fun readable(): Bool => false
  fun received(q: _Requests, message: _Message): _RequestAction ? => error

trait val _SendingControl is (_NoReply & _NoBoundary)
  fun ready(q: _Requests) ? => error
  fun write(q: _Requests) ? => error
  fun drain(q: _Requests, frames: U64) ? => error

interface val _RequestPhase
  fun boundary(q: _Requests, frame: U64, done: Bool) ?
  fun confirmed(): Bool
  fun readable(): Bool
  fun received(q: _Requests, message: _Message): _RequestAction ?
  fun sent(q: _Requests): _RequestAction ?
  fun ready(q: _Requests) ?
  fun write(q: _Requests) ?
  fun drain(q: _Requests, frames: U64) ?

primitive _WaitHello is _ExpectReply
  fun received(q: _Requests, message: _Message): _RequestAction ? =>
    match message
    | _Mismatch => _Mismatch
    | _Hello => q.phase = _WaitSink; _Hello
    else error
    end

  fun sent(q: _Requests): _RequestAction ? => error

primitive _WaitSink is _ExpectReply
  fun received(q: _Requests, message: _Message): _RequestAction ? =>
    if message isnt _Ready then error end
    if q.exchange.answer()? then _open(q) end

  fun sent(q: _Requests): _RequestAction =>
    if q.exchange.sent() then _open(q) end

  fun _open(q: _Requests): _OpenInput =>
    q.phase = _WaitInput
    _OpenInput

primitive _WaitInput is (_NoReply & _NoBoundary)
  fun confirmed(): Bool => false

  fun ready(q: _Requests) =>
    q.phase = if q.merged then _WaitBound else _Announcing end

  fun sent(q: _Requests): _RequestAction ? => error
  fun write(q: _Requests) ? => error
  fun drain(q: _Requests, frames: U64) ? => error

primitive _WaitBound is _ExpectReply
  fun received(q: _Requests, message: _Message): _RequestAction ? =>
    if message isnt _BothBound then error end
    if q.exchange.answer()? then _start(q) end

  fun sent(q: _Requests): _RequestAction =>
    if q.exchange.sent() then _start(q) end

  fun _start(q: _Requests): _Started =>
    q.phase = _CanWrite
    _Started

primitive _Announcing is _SendingControl
  fun confirmed(): Bool => false

  fun sent(q: _Requests): _RequestAction =>
    q.phase = _CanWrite
    _Started

primitive _CanWrite is (_NoReply & _NoBoundary)
  fun confirmed(): Bool => false

  fun write(q: _Requests) ? =>
    q.sequence = q.sequence +? 1
    q.phase = _WaitCredit

  fun drain(q: _Requests, frames: U64) =>
    q.count = frames
    q.phase = _WaitDrained

  fun sent(q: _Requests): _RequestAction ? => error
  fun ready(q: _Requests) ? => error

primitive _WaitCredit is _ExpectReply
  fun received(q: _Requests, message: _Message): _RequestAction ? =>
    match message
    | (_Busy, let seq: U64) if seq == q.sequence =>
      if q.exchange.answered() then error end
      _Silence
    | (_Credit, let seq: U64) if seq == q.sequence =>
      if q.exchange.answer()? then _release(q) end
    else error
    end

  fun sent(q: _Requests): _RequestAction =>
    if q.exchange.sent() then _release(q) else _Silence end

  fun _release(q: _Requests): _Release =>
    q.phase = if q.expanding then _BetweenValues else _CanWrite end
    _Release

primitive _BetweenValues is _NoReply
  fun confirmed(): Bool => false
  fun sent(q: _Requests): _RequestAction ? => error
  fun ready(q: _Requests) ? => error
  fun drain(q: _Requests, frames: U64) ? => error
  fun write(q: _Requests) ? => _CanWrite.write(q)?

  fun boundary(q: _Requests, frame: U64, done: Bool) ? =>
    if (frame == 0) or ((q.frame != 0) and (frame != q.frame)) then error end
    q.frame = frame
    q.phase = if done then _WaitFrameClosed else _SendingProgress end

primitive _SendingProgress is _SendingControl
  fun confirmed(): Bool => false

  fun sent(q: _Requests): _RequestAction =>
    q.phase = _BetweenValues
    _AdvanceFrame

primitive _WaitFrameClosed is _ExpectReply
  fun received(q: _Requests, message: _Message): _RequestAction ? =>
    match message
    | (_FrameClosed, let seq: U64, let frame: U64)
      if (seq == q.sequence) and (frame == q.frame)
    =>
      if q.exchange.answer()? then _close(q) end
    else error
    end

  fun sent(q: _Requests): _RequestAction =>
    if q.exchange.sent() then _close(q) else _Silence end

  fun _close(q: _Requests): _AdvanceFrame =>
    q.frame = 0
    q.phase = _CanWrite
    _AdvanceFrame

primitive _WaitDrained is _ExpectReply
  fun received(q: _Requests, message: _Message): _RequestAction ? =>
    match message
    | (_Joining, let last: U64, let count: U64) =>
      if (not q.merged) or q.exchange.answered() or
        (last != q.sequence) or (count != q.count)
      then
        error
      end
      _WaitDrain
    | (_Drained, let seq: U64, let n: U64) =>
      if (seq != q.sequence) or (n != q.count) then error end
      if q.exchange.answer()? then _ack(q) end
    else error
    end

  fun sent(q: _Requests): _RequestAction =>
    if q.exchange.sent() then _ack(q) else _WaitDrain end

  fun _ack(q: _Requests): _Confirm =>
    q.phase = _Confirming
    _Confirm

primitive _Confirming is _SendingControl
  fun confirmed(): Bool => false

  fun sent(q: _Requests): _RequestAction =>
    q.phase = _SentConfirm
    _ClosePeer

primitive _SentConfirm is _SendingControl
  fun confirmed(): Bool => true
  fun sent(q: _Requests): _RequestAction ? => error
