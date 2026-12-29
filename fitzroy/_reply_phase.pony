class _Counts
  let _strict: Bool
  var _base_frame: U64
  var sequence: U64 = 0
  var _last: U64

  new create(strict: Bool, base_frame': U64 = 0) =>
    _strict = strict
    _base_frame = base_frame'
    _last = base_frame'

  fun base_frame(): U64 => _base_frame
  fun last_frame(): U64 => _last

  fun ref reset(base_frame': U64) =>
    _base_frame = base_frame'
    sequence = 0
    _last = base_frame'

  fun ref advance() ? => sequence = sequence +? 1

  fun ref complete(seq: U64, frame: U64) ? =>
    if (seq != sequence) or (frame == 0) or (frame <= _base_frame) or
      (frame < _last)
    then
      error
    end
    if _strict then
      let expected = _base_frame +? seq
      if frame != expected then error end
    end
    _last = frame

  fun valid(seq: U64, count: U64): Bool =>
    if (seq != sequence) or (count < _last) then return false end
    if _strict then
      try count == (_base_frame +? seq) else false end
    else
      true
    end

primitive _CloseFrame
primitive _ScheduleClosed
primitive _WaitValue
primitive _StartRight
primitive _OpenSink
primitive _ScheduleCredit
primitive _ScheduleDrained
primitive _ReplaceJoining
primitive _ReplaceBusy
primitive _WaitConfirm

type _ReplyAction is
  ( _Mismatch | _OpenSink | _Started | _End | _WaitConfirm
    | _ClosePeer | _ScheduleCredit | _ScheduleDrained | _ReplaceBusy
    | _Credit | _Drained | _Busy | _Ready | _Joining | _ReplaceJoining
    | _BothBound | _CloseFrame | _ScheduleClosed | _WaitValue | None )

class _Replies
  var phase: _ReplyPhase = _WaitMatch
  embed exchange: _Exchange = _Exchange
  embed counts: _Counts
  var count: U64 = 0
  let merged: Bool
  let expanding: Bool

  new create(strict: Bool, merged': Bool = false, expanding': Bool = false) =>
    expanding = expanding'
    merged = merged'
    counts = _Counts(strict)

  fun confirmed(): Bool => phase.confirmed()
  fun readable(): Bool => phase.readable() and (not exchange.answered())

  fun defer_drain(): Bool =>
    (not merged) and phase.defer_drain() and exchange.answered()

  fun ref received(message: _Message): (_ReplyAction | _Data) ? =>
    phase.received(this, message)?

  fun ref released(idle: Bool): _ReplyAction ? => phase.released(this, idle)?

  fun ref accepted(): (_StartRight | None) => phase.accepted(this)
  fun ref sent(): _ReplyAction => phase.sent(this)
  fun ref connected(): _ReplyAction ? => phase.connected(this)?
  fun ref tick(idle: Bool): _ReplyAction ? => phase.tick(idle)?

  fun ref completed(seq: U64, frame: U64, link: _WriteStatus): _ReplyAction ? =>
    phase.completed(this, seq, frame, link)?

  fun ref drained(idle: Bool, refused: Bool = false): _ReplyAction ? =>
    phase.drained(this, idle, refused)?

interface box _WriteStatus
  fun idle(): Bool
  fun refused(): Bool

trait val _NoDefer
  fun defer_drain(): Bool => false

trait val _NoRelease
  fun released(r: _Replies, idle: Bool): _ReplyAction ? => error

trait val _NoTick
  fun tick(idle: Bool): _ReplyAction ? => error

trait val _NoTransfer
  fun completed(r: _Replies, seq: U64, frame: U64, link: _WriteStatus)
    : _ReplyAction ?
  =>
    error

trait val _ExpectRequest is (_NoTransfer & _NoRelease & _NoTick)
  fun confirmed(): Bool => false
  fun readable(): Bool => true
  fun accepted(r: _Replies): (_StartRight | None) => None
  fun connected(r: _Replies): _ReplyAction ? => error

  fun drained(r: _Replies, idle: Bool, refused: Bool): _ReplyAction ? =>
    error

trait val _NoRequest is (_NoTransfer & _NoDefer)
  fun readable(): Bool => false
  fun received(r: _Replies, message: _Message): _ReplyAction ? => error

trait val _SendingReply is (_NoRequest & _NoTick)
  fun connected(r: _Replies): _ReplyAction ? => error

  fun drained(r: _Replies, idle: Bool, refused: Bool): _ReplyAction ? =>
    error

trait val _PendingReply is (_SendingReply & _NoRelease)
  fun confirmed(): Bool => false
  fun accepted(r: _Replies): (_StartRight | None) => None

trait val _OfferingReply is (_SendingReply & _NoRelease)
  fun confirmed(): Bool => false
  fun sent(r: _Replies): _ReplyAction => None

interface val _ReplyPhase
  fun released(r: _Replies, idle: Bool): _ReplyAction ?
  fun confirmed(): Bool
  fun readable(): Bool
  fun defer_drain(): Bool
  fun received(r: _Replies, message: _Message): (_ReplyAction | _Data) ?
  fun accepted(r: _Replies): (_StartRight | None)
  fun sent(r: _Replies): _ReplyAction
  fun connected(r: _Replies): _ReplyAction ?
  fun tick(idle: Bool): _ReplyAction ?

  fun completed(r: _Replies, seq: U64, frame: U64, link: _WriteStatus)
    : _ReplyAction ?

  fun drained(r: _Replies, idle: Bool, refused: Bool): _ReplyAction ?

primitive _WaitMatch is (_ExpectRequest & _NoDefer)
  fun received(r: _Replies, message: _Message): (_ReplyAction | _Data) ? =>
    match message
    | _Mismatch => _Mismatch
    | _Hello => if r.exchange.answer()? then _open(r) end
    else error
    end

  fun sent(r: _Replies): _ReplyAction =>
    if r.exchange.sent() then _open(r) end

  fun _open(r: _Replies): _OpenSink =>
    r.phase = _OpeningSink
    _OpenSink

primitive _OpeningSink is (_NoRequest & _NoRelease & _NoTick)
  fun confirmed(): Bool => false

  fun connected(r: _Replies): _ReplyAction =>
    r.phase = _WaitStart
    _Ready

  fun accepted(r: _Replies): (_StartRight | None) => None
  fun sent(r: _Replies): _ReplyAction => None

  fun drained(r: _Replies, idle: Bool, refused: Bool): _ReplyAction ? =>
    error

primitive _WaitStart is _ExpectRequest
  fun defer_drain(): Bool => true

  fun received(r: _Replies, message: _Message): (_ReplyAction | _Data) ? =>
    if message isnt _Started then error end
    if r.exchange.answer()? then _start(r) end

  fun sent(r: _Replies): _ReplyAction =>
    if r.exchange.sent() then _start(r) end

  fun _start(r: _Replies): _Started =>
    r.phase = if r.merged then _BindingRight else _Serving end
    _Started

primitive _BindingRight is (_NoRequest & _NoRelease & _NoTick)
  fun confirmed(): Bool => false
  fun accepted(r: _Replies): (_StartRight | None) => None
  fun sent(r: _Replies): _ReplyAction => None

  fun drained(r: _Replies, idle: Bool, refused: Bool): _ReplyAction ? =>
    error

  fun connected(r: _Replies): _ReplyAction =>
    r.phase = _OfferBound
    _BothBound

primitive _OfferBound is _OfferingReply
  fun accepted(r: _Replies): (_StartRight | None) =>
    r.phase = _Serving
    _StartRight

primitive _Serving is (_ExpectRequest & _NoDefer)
  fun received(r: _Replies, message: _Message): (_ReplyAction | _Data) ? =>
    match message
    | _Data =>
      r.counts.advance()?
      r.phase = _Processing
      _Data
    | (_End, let seq: U64, let count: U64) =>
      if not r.counts.valid(seq, count) then error end
      r.phase = if r.merged then _JoiningInputs else _FlushSink end
      r.count = count
      _End
    else error
    end

  fun sent(r: _Replies): _ReplyAction => None

primitive _Processing is (_NoDefer & _NoRelease)
  fun confirmed(): Bool => false

  fun tick(idle: Bool): _ReplyAction =>
    if idle then _Busy end

  fun completed(r: _Replies, seq: U64, frame: U64, link: _WriteStatus)
    : _ReplyAction ?
  =>
    r.counts.complete(seq, frame)?
    // Only Busy can be refused here. The previous credit had to be
    // accepted before this transfer could start.
    if link.refused() then
      r.phase = _OfferCredit
      _ReplaceBusy
    elseif link.idle() then
      r.phase = _OfferCredit
      _Credit
    else
      r.phase = _PendingCredit
      None
    end

  fun readable(): Bool => false
  fun received(r: _Replies, message: _Message): _ReplyAction ? => error
  fun accepted(r: _Replies): (_StartRight | None) => None
  fun sent(r: _Replies): _ReplyAction => None
  fun connected(r: _Replies): _ReplyAction ? => error

  fun drained(r: _Replies, idle: Bool, refused: Bool): _ReplyAction ? =>
    error

primitive _PendingCredit is _PendingReply
  fun sent(r: _Replies): _ReplyAction =>
    r.phase = _OfferCredit
    _ScheduleCredit

primitive _OfferCredit is _OfferingReply
  fun accepted(r: _Replies): (_StartRight | None) =>
    r.phase = if r.expanding then _AwaitValue else _Serving end
    None

primitive _AwaitValue is (_ExpectRequest & _NoDefer)
  fun sent(r: _Replies): _ReplyAction => _WaitValue

  fun received(r: _Replies, message: _Message): (_ReplyAction | _Data) ? =>
    match message
    | _Data => _Serving.received(r, message)?
    | (let kind: (_FrameEnd | _FrameProgress), let seq: U64, let frame: U64) =>
      if (seq != r.counts.sequence) or (frame != r.counts.last_frame()) then
        error
      end
      if kind is _FrameProgress then return _WaitValue end
      r.phase = _ReleasingFrame
      _CloseFrame
    else error
    end

primitive _ReleasingFrame is _SendingReply
  fun confirmed(): Bool => false
  fun sent(r: _Replies): _ReplyAction => None
  fun accepted(r: _Replies): (_StartRight | None) => None

  fun released(r: _Replies, idle: Bool): _ReplyAction =>
    if idle then
      r.phase = _OfferClosed
      _ScheduleClosed
    else
      r.phase = _PendingClosed
      None
    end

primitive _PendingClosed is _PendingReply
  fun sent(r: _Replies): _ReplyAction =>
    r.phase = _OfferClosed
    _ScheduleClosed

primitive _OfferClosed is _OfferingReply
  fun accepted(r: _Replies): (_StartRight | None) =>
    r.phase = _Serving
    None

primitive _JoiningInputs is (_NoRequest & _NoRelease)
  fun confirmed(): Bool => false
  fun tick(idle: Bool): _ReplyAction => if idle then _Joining end

  fun drained(r: _Replies, idle: Bool, refused: Bool): _ReplyAction =>
    if refused then
      r.phase = _OfferDrained
      _ReplaceJoining
    else _FlushSink.drained(r, idle, false)
    end

  fun accepted(r: _Replies): (_StartRight | None) => None
  fun sent(r: _Replies): _ReplyAction => None
  fun connected(r: _Replies): _ReplyAction ? => error

primitive _FlushSink is (_NoRequest & _NoRelease & _NoTick)
  fun confirmed(): Bool => false

  fun drained(r: _Replies, idle: Bool, refused: Bool): _ReplyAction =>
    if idle then
      r.phase = _OfferDrained
      _Drained
    else
      r.phase = _PendingDrained
      None
    end

  fun accepted(r: _Replies): (_StartRight | None) => None
  fun sent(r: _Replies): _ReplyAction => None
  fun connected(r: _Replies): _ReplyAction ? => error

primitive _PendingDrained is _PendingReply
  fun sent(r: _Replies): _ReplyAction =>
    r.phase = _OfferDrained
    _ScheduleDrained

primitive _OfferDrained is _OfferingReply
  fun accepted(r: _Replies): (_StartRight | None) =>
    r.phase = _ConfirmWait
    None

primitive _ConfirmWait is (_ExpectRequest & _NoDefer)
  fun received(r: _Replies, message: _Message): (_ReplyAction | _Data) ? =>
    match message
    | (_Confirm, let seq: U64, let n: U64) =>
      if (seq != r.counts.sequence) or (n != r.count) then error end
      if r.exchange.answer()? then _close(r) end
    else error
    end

  fun sent(r: _Replies): _ReplyAction =>
    if r.exchange.sent() then _close(r) else _WaitConfirm end

  fun _close(r: _Replies): _ClosePeer =>
    r.phase = _GotConfirm
    _ClosePeer

primitive _GotConfirm is (_SendingReply & _NoRelease)
  fun confirmed(): Bool => true
  fun accepted(r: _Replies): (_StartRight | None) => None
  fun sent(r: _Replies): _ReplyAction => None
