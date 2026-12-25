class val _CoordReqPlan
  let state: _ListenerDiskState

  new val create(state': _ListenerDiskState) => state = state'

class val _CoordReqSend
  let control: _CoordControl

  new val create(control': _CoordControl) => control = control'

class val _CoordReqReplace
  let control: _CoordControl

  new val create(control': _CoordControl) => control = control'

class val _CoordReqSchedule
  let control: _CoordControl

  new val create(control': _CoordControl) => control = control'

class val _CoordReqConfirm
  let control: _CoordConfirm

  new val create(control': _CoordConfirm) => control = control'

class val _CoordReqPreparedReady
  let cp_id: U64
  let position: U64
  let digest: _Bytes

  new val create(cp_id': U64, position': U64, digest': _Bytes) =>
    cp_id = cp_id'
    position = position'
    digest = digest'

class val _CoordReqCommittedDone
  let cp_id: U64
  let position: U64

  new val create(cp_id': U64, position': U64) =>
    cp_id = cp_id'
    position = position'

class val _CoordReqRemoteReject
  let reason: String

  new val create(reason': String) => reason = reason'

class val _CoordReqCloseAfterReject
  let reason: String

  new val create(reason': String) => reason = reason'

primitive _CoordReqOpenInput
primitive _CoordReqStarted
primitive _CoordReqSilence
primitive _CoordReqRelease
primitive _CoordReqWaitDrain
primitive _CoordReqClosePeer

type _CoordRequestAction is
  ( _CoordReqPlan
  | _CoordReqSend
  | _CoordReqReplace
  | _CoordReqSchedule
  | _CoordReqConfirm
  | _CoordReqPreparedReady
  | _CoordReqCommittedDone
  | _CoordReqRemoteReject
  | _CoordReqCloseAfterReject
  | _CoordReqOpenInput
  | _CoordReqStarted
  | _CoordReqSilence
  | _CoordReqRelease
  | _CoordReqWaitDrain
  | _CoordReqClosePeer
  | None )

class _CoordRequests
  var phase: _CoordRequestPhase = _CoordReqWaitHello
  embed exchange: _Exchange = _Exchange
  var active_epoch: U64 = 0
  var sequence: U64 = 0
  var count: U64 = 0
  var last_cp_id: U64 = 0
  var last_saved_pos: U64 = 0

  fun confirmed(): Bool => phase.confirmed()
  fun reject_reason(): (String | None) => phase.reject_reason()
  fun readable(): Bool => phase.readable() and (not exchange.answered())

  fun ref received(message: _CoordMessage): _CoordRequestAction ? =>
    phase.received(this, message)?

  fun ref accepted() => phase.accepted(this)

  fun ref sent(): _CoordRequestAction ? => phase.sent(this)?

  fun ref tick(idle: Bool): _CoordRequestAction ? => phase.tick(this, idle)?

  fun ref plan_ready(msg: _RecoverMsg, link: _WriteStatus)
    : _CoordRequestAction ?
  =>
    phase.plan_ready(this, msg, link)?

  fun ref plan_rejected(reason: String, link: _WriteStatus)
    : _CoordRequestAction ?
  =>
    phase.plan_rejected(this, reason, link)?

  fun ref ready(): _CoordRequestAction ? => phase.ready(this)?

  fun ref write() ? => phase.write(this)?

  fun ref prepare(cp_id: U64, pos: U64): _CoordRequestAction ? =>
    phase.prepare(this, cp_id, pos)?

  fun ref local_committed(link: _WriteStatus): _CoordRequestAction ? =>
    phase.local_committed(this, link)?

  fun ref drain(frames: U64): _CoordRequestAction ? =>
    phase.drain(this, frames)?

trait val _CoordReqUnconfirmed is _CoordRequestPhase
  fun confirmed(): Bool => false

trait val _CoordReqNoReject is _CoordRequestPhase
  fun reject_reason(): (String | None) => None

trait val _CoordReqNoWork is _CoordRequestPhase
  fun plan_ready(q: _CoordRequests, msg: _RecoverMsg, link: _WriteStatus)
    : _CoordRequestAction ?
  =>
    error

  fun plan_rejected(q: _CoordRequests, reason: String, link: _WriteStatus)
    : _CoordRequestAction ?
  =>
    error

  fun ready(q: _CoordRequests): _CoordRequestAction ? => error
  fun write(q: _CoordRequests) ? => error

  fun prepare(q: _CoordRequests, cp_id: U64, pos: U64): _CoordRequestAction ? =>
    error

  fun local_committed(q: _CoordRequests, link: _WriteStatus)
    : _CoordRequestAction ?
  =>
    error

  fun drain(q: _CoordRequests, frames: U64): _CoordRequestAction ? => error

trait val _CoordReqNoTick is _CoordRequestPhase
  fun tick(q: _CoordRequests, idle: Bool): _CoordRequestAction ? => error

trait val _CoordReqNoAccept is _CoordRequestPhase
  fun accepted(q: _CoordRequests) => None

trait val _CoordReqNoRead is _CoordRequestPhase
  fun readable(): Bool => false

  fun received(q: _CoordRequests, message: _CoordMessage)
    : _CoordRequestAction ?
  =>
    error

trait val _CoordReqNoSent is _CoordRequestPhase
  fun sent(q: _CoordRequests): _CoordRequestAction ? => error

trait val _CoordReqExpect
  is ( _CoordReqUnconfirmed
    & _CoordReqNoReject
    & _CoordReqNoWork
    & _CoordReqNoTick
    & _CoordReqNoAccept )
  fun readable(): Bool => true

trait val _CoordRequestPhase
  fun confirmed(): Bool
  fun reject_reason(): (String | None)
  fun readable(): Bool

  fun received(q: _CoordRequests, message: _CoordMessage)
    : _CoordRequestAction ?

  fun accepted(q: _CoordRequests)
  fun sent(q: _CoordRequests): _CoordRequestAction ?
  fun tick(q: _CoordRequests, idle: Bool): _CoordRequestAction ?

  fun plan_ready(q: _CoordRequests, msg: _RecoverMsg, link: _WriteStatus)
    : _CoordRequestAction ?

  fun plan_rejected(q: _CoordRequests, reason: String, link: _WriteStatus)
    : _CoordRequestAction ?

  fun ready(q: _CoordRequests): _CoordRequestAction ?
  fun write(q: _CoordRequests) ?
  fun prepare(q: _CoordRequests, cp_id: U64, pos: U64): _CoordRequestAction ?

  fun local_committed(q: _CoordRequests, link: _WriteStatus)
    : _CoordRequestAction ?

  fun drain(q: _CoordRequests, frames: U64): _CoordRequestAction ?

primitive _CoordReqWaitHello is (_CoordReqExpect & _CoordReqNoSent)
  fun received(q: _CoordRequests, message: _CoordMessage)
    : _CoordRequestAction ?
  =>
    match message
    | _CoordMismatch =>
      let reason = "peer / job mismatch"
      q.phase = _CoordReqOfferReject(reason)
      _CoordReqSend(_CoordReject(reason))
    | let h: _CoordHello =>
      q.phase = _CoordReqPlanning
      _CoordReqPlan(h.state)
    | let rj: _CoordReject =>
      q.phase = _CoordReqFailed
      _CoordReqRemoteReject(rj.reason)
    else error
    end

primitive _CoordReqPlanning
  is ( _CoordReqUnconfirmed
    & _CoordReqNoReject
    & _CoordReqNoRead
    & _CoordReqNoAccept )
  fun sent(q: _CoordRequests): _CoordRequestAction => None

  fun tick(q: _CoordRequests, idle: Bool): _CoordRequestAction =>
    if idle then _CoordReqSend(_CoordBusy(0, 0)) end

  fun plan_ready(q: _CoordRequests, msg: _RecoverMsg, link: _WriteStatus)
    : _CoordRequestAction ?
  =>
    if not msg.valid() then error end
    (let target_cp_id, let target_pos) = msg.target()
    q.active_epoch = msg.active_epoch
    q.last_cp_id = target_cp_id
    q.last_saved_pos = target_pos
    if link.refused() then
      q.phase = _CoordReqOfferRecover
      _CoordReqReplace(_CoordRecover(msg))
    elseif link.idle() then
      q.phase = _CoordReqOfferRecover
      _CoordReqSend(_CoordRecover(msg))
    else
      q.phase = _CoordReqPendingRecover(msg)
      None
    end

  fun plan_rejected(q: _CoordRequests, reason: String, link: _WriteStatus)
    : _CoordRequestAction ?
  =>
    let wire_reason = _CoordSignals.wire_reject_reason(reason)?
    if link.refused() then
      q.phase = _CoordReqOfferReject(reason)
      _CoordReqReplace(_CoordReject(wire_reason))
    elseif link.idle() then
      q.phase = _CoordReqOfferReject(reason)
      _CoordReqSend(_CoordReject(wire_reason))
    else
      q.phase = _CoordReqPendingReject(reason, wire_reason)
      None
    end

  fun ready(q: _CoordRequests): _CoordRequestAction ? => error
  fun write(q: _CoordRequests) ? => error

  fun prepare(q: _CoordRequests, cp_id: U64, pos: U64): _CoordRequestAction ? =>
    error

  fun local_committed(q: _CoordRequests, link: _WriteStatus)
    : _CoordRequestAction ?
  =>
    error

  fun drain(q: _CoordRequests, frames: U64): _CoordRequestAction ? => error

class val _CoordReqPendingRecover
  is ( _CoordReqUnconfirmed
    & _CoordReqNoReject
    & _CoordReqNoWork
    & _CoordReqNoTick
    & _CoordReqNoAccept
    & _CoordReqNoRead )
  let _msg: _RecoverMsg

  new val create(msg': _RecoverMsg) => _msg = msg'

  fun sent(q: _CoordRequests): _CoordRequestAction =>
    q.phase = _CoordReqOfferRecover
    _CoordReqSchedule(_CoordRecover(_msg))

primitive _CoordReqOfferRecover
  is ( _CoordReqUnconfirmed
    & _CoordReqNoReject
    & _CoordReqNoWork
    & _CoordReqNoTick
    & _CoordReqNoRead
    & _CoordReqNoSent )
  fun accepted(q: _CoordRequests) => q.phase = _CoordReqWaitReady

primitive _CoordReqWaitReady is _CoordReqExpect
  fun received(q: _CoordRequests, message: _CoordMessage)
    : _CoordRequestAction ?
  =>
    match message
    | let rj: _CoordReject =>
      if q.exchange.answered() then error end
      q.phase = _CoordReqFailed
      _CoordReqRemoteReject(rj.reason)
    | let b: _CoordBusy if (b.epoch == q.active_epoch) and (b.sequence == 0) =>
      if q.exchange.answered() then error end
      _CoordReqSilence
    | let r: _CoordReady if r.epoch == q.active_epoch =>
      if q.exchange.answer()? then _open(q) end
    else error
    end

  fun sent(q: _CoordRequests): _CoordRequestAction =>
    if q.exchange.sent() then _open(q) else _CoordReqSilence end

  fun _open(q: _CoordRequests): _CoordReqOpenInput =>
    q.phase = _CoordReqWaitInput
    _CoordReqOpenInput

primitive _CoordReqWaitInput
  is ( _CoordReqUnconfirmed
    & _CoordReqNoReject
    & _CoordReqNoTick
    & _CoordReqNoAccept
    & _CoordReqNoRead
    & _CoordReqNoSent )
  fun plan_ready(q: _CoordRequests, msg: _RecoverMsg, link: _WriteStatus)
    : _CoordRequestAction ?
  =>
    error

  fun plan_rejected(q: _CoordRequests, reason: String, link: _WriteStatus)
    : _CoordRequestAction ?
  =>
    error

  fun ready(q: _CoordRequests): _CoordRequestAction =>
    q.phase = _CoordReqAnnouncing
    _CoordReqSend(_CoordStarted(q.active_epoch))

  fun write(q: _CoordRequests) ? => error

  fun prepare(q: _CoordRequests, cp_id: U64, pos: U64): _CoordRequestAction ? =>
    error

  fun local_committed(q: _CoordRequests, link: _WriteStatus)
    : _CoordRequestAction ?
  =>
    error

  fun drain(q: _CoordRequests, frames: U64): _CoordRequestAction ? => error

primitive _CoordReqAnnouncing
  is ( _CoordReqUnconfirmed
    & _CoordReqNoReject
    & _CoordReqNoWork
    & _CoordReqNoTick
    & _CoordReqNoAccept
    & _CoordReqNoRead )
  fun sent(q: _CoordRequests): _CoordRequestAction =>
    q.phase = _CoordReqCanWrite
    _CoordReqStarted

primitive _CoordReqCanWrite
  is ( _CoordReqUnconfirmed
    & _CoordReqNoReject
    & _CoordReqNoTick
    & _CoordReqNoAccept
    & _CoordReqNoRead
    & _CoordReqNoSent )
  fun plan_ready(q: _CoordRequests, msg: _RecoverMsg, link: _WriteStatus)
    : _CoordRequestAction ?
  =>
    error

  fun plan_rejected(q: _CoordRequests, reason: String, link: _WriteStatus)
    : _CoordRequestAction ?
  =>
    error

  fun ready(q: _CoordRequests): _CoordRequestAction ? => error

  fun write(q: _CoordRequests) ? =>
    q.sequence = q.sequence +? 1
    q.phase = _CoordReqWaitCredit

  fun prepare(q: _CoordRequests, cp_id: U64, pos: U64): _CoordRequestAction ? =>
    let expected_cp = q.last_cp_id +? 1
    if (cp_id != expected_cp) or (pos <= q.last_saved_pos) then error end
    q.phase = _CoordReqWaitPrepared(cp_id, pos)
    _CoordReqSend(_CoordPrepare(q.active_epoch, cp_id, pos))

  fun local_committed(q: _CoordRequests, link: _WriteStatus)
    : _CoordRequestAction ?
  =>
    error

  fun drain(q: _CoordRequests, frames: U64): _CoordRequestAction ? =>
    if frames < q.last_saved_pos then error end
    q.count = frames
    q.phase = _CoordReqWaitDrained
    _CoordReqSend(_CoordEnd(q.active_epoch, q.sequence, frames))

primitive _CoordReqWaitCredit is _CoordReqExpect
  fun received(q: _CoordRequests, message: _CoordMessage)
    : _CoordRequestAction ?
  =>
    match message
    | let b: _CoordBusy
      if (b.epoch == q.active_epoch) and (b.sequence == q.sequence)
    =>
      if q.exchange.answered() then error end
      _CoordReqSilence
    | let c: _CoordCredit
      if (c.epoch == q.active_epoch) and (c.sequence == q.sequence)
    =>
      if q.exchange.answer()? then _release(q) end
    else error
    end

  fun sent(q: _CoordRequests): _CoordRequestAction =>
    if q.exchange.sent() then _release(q) else _CoordReqSilence end

  fun _release(q: _CoordRequests): _CoordReqRelease =>
    q.phase = _CoordReqCanWrite
    _CoordReqRelease

class val _CoordReqWaitPrepared is _CoordReqExpect
  let _cp_id: U64
  let _pos: U64

  new val create(cp_id': U64, pos': U64) =>
    _cp_id = cp_id'
    _pos = pos'

  fun received(q: _CoordRequests, message: _CoordMessage)
    : _CoordRequestAction ?
  =>
    match message
    | let b: _CoordBusy if (b.epoch == q.active_epoch) and (b.sequence == 0) =>
      if q.exchange.answered() then error end
      _CoordReqSilence
    | let pd: _CoordPrepared
      if (pd.epoch == q.active_epoch) and (pd.cp_id == _cp_id) and
        (pd.digest.size() == 32)
    =>
      if q.exchange.answer()? then
        q.phase = _CoordReqCommittingLocal(_cp_id, _pos)
        _CoordReqPreparedReady(_cp_id, _pos, pd.digest)
      else
        q.phase = _CoordReqWaitPrepareSent(_cp_id, _pos, pd.digest)
        None
      end
    else error
    end

  fun sent(q: _CoordRequests): _CoordRequestAction =>
    if q.exchange.sent() then
      _Unreachable()
      None
    else
      _CoordReqSilence
    end

class val _CoordReqWaitPrepareSent
  is ( _CoordReqUnconfirmed
    & _CoordReqNoReject
    & _CoordReqNoWork
    & _CoordReqNoTick
    & _CoordReqNoAccept
    & _CoordReqNoRead )
  let _cp_id: U64
  let _pos: U64
  let _digest: _Bytes

  new val create(cp_id': U64, pos': U64, digest': _Bytes) =>
    _cp_id = cp_id'
    _pos = pos'
    _digest = digest'

  fun sent(q: _CoordRequests): _CoordRequestAction ? =>
    if not q.exchange.sent() then error end
    q.phase = _CoordReqCommittingLocal(_cp_id, _pos)
    _CoordReqPreparedReady(_cp_id, _pos, _digest)

class val _CoordReqCommittingLocal
  is ( _CoordReqUnconfirmed
    & _CoordReqNoReject
    & _CoordReqNoRead
    & _CoordReqNoAccept )
  let _cp_id: U64
  let _pos: U64

  new val create(cp_id': U64, pos': U64) =>
    _cp_id = cp_id'
    _pos = pos'

  fun sent(q: _CoordRequests): _CoordRequestAction => None

  fun tick(q: _CoordRequests, idle: Bool): _CoordRequestAction =>
    if idle then _CoordReqSend(_CoordBusy(q.active_epoch, 0)) end

  fun plan_ready(q: _CoordRequests, msg: _RecoverMsg, link: _WriteStatus)
    : _CoordRequestAction ?
  =>
    error

  fun plan_rejected(q: _CoordRequests, reason: String, link: _WriteStatus)
    : _CoordRequestAction ?
  =>
    error

  fun ready(q: _CoordRequests): _CoordRequestAction ? => error
  fun write(q: _CoordRequests) ? => error

  fun prepare(q: _CoordRequests, cp_id: U64, pos: U64): _CoordRequestAction ? =>
    error

  fun local_committed(q: _CoordRequests, link: _WriteStatus)
    : _CoordRequestAction
  =>
    q.last_cp_id = _cp_id
    q.last_saved_pos = _pos
    if link.refused() then
      q.phase = _CoordReqOfferCommit(_cp_id, _pos)
      _CoordReqReplace(_CoordCommit(q.active_epoch, _cp_id))
    elseif link.idle() then
      q.phase = _CoordReqOfferCommit(_cp_id, _pos)
      _CoordReqSend(_CoordCommit(q.active_epoch, _cp_id))
    else
      q.phase = _CoordReqPendingCommit(_cp_id, _pos)
      None
    end

  fun drain(q: _CoordRequests, frames: U64): _CoordRequestAction ? => error

class val _CoordReqPendingCommit
  is ( _CoordReqUnconfirmed
    & _CoordReqNoReject
    & _CoordReqNoWork
    & _CoordReqNoTick
    & _CoordReqNoAccept
    & _CoordReqNoRead )
  let _cp_id: U64
  let _pos: U64

  new val create(cp_id': U64, pos': U64) =>
    _cp_id = cp_id'
    _pos = pos'

  fun sent(q: _CoordRequests): _CoordRequestAction =>
    q.phase = _CoordReqOfferCommit(_cp_id, _pos)
    _CoordReqSchedule(_CoordCommit(q.active_epoch, _cp_id))

class val _CoordReqOfferCommit
  is ( _CoordReqUnconfirmed
    & _CoordReqNoReject
    & _CoordReqNoWork
    & _CoordReqNoTick
    & _CoordReqNoRead
    & _CoordReqNoSent )
  let _cp_id: U64
  let _pos: U64

  new val create(cp_id': U64, pos': U64) =>
    _cp_id = cp_id'
    _pos = pos'

  fun accepted(q: _CoordRequests) =>
    q.phase = _CoordReqWaitCommitted(_cp_id, _pos)

class val _CoordReqWaitCommitted is _CoordReqExpect
  let _cp_id: U64
  let _pos: U64

  new val create(cp_id': U64, pos': U64) =>
    _cp_id = cp_id'
    _pos = pos'

  fun received(q: _CoordRequests, message: _CoordMessage)
    : _CoordRequestAction ?
  =>
    match message
    | let b: _CoordBusy if (b.epoch == q.active_epoch) and (b.sequence == 0) =>
      if q.exchange.answered() then error end
      _CoordReqSilence
    | let cd: _CoordCommitted
      if (cd.epoch == q.active_epoch) and (cd.cp_id == _cp_id)
    =>
      if q.exchange.answer()? then _done(q) end
    else error
    end

  fun sent(q: _CoordRequests): _CoordRequestAction =>
    if q.exchange.sent() then _done(q) else _CoordReqSilence end

  fun _done(q: _CoordRequests): _CoordReqCommittedDone =>
    q.phase = _CoordReqCanWrite
    _CoordReqCommittedDone(_cp_id, _pos)

primitive _CoordReqWaitDrained is _CoordReqExpect
  fun received(q: _CoordRequests, message: _CoordMessage)
    : _CoordRequestAction ?
  =>
    match message
    | let d: _CoordDrained
      if (d.epoch == q.active_epoch) and (d.sequence == q.sequence) and
        (d.count == q.count)
    =>
      if q.exchange.answer()? then _ack(q) end
    else error
    end

  fun sent(q: _CoordRequests): _CoordRequestAction =>
    if q.exchange.sent() then _ack(q) else _CoordReqWaitDrain end

  fun _ack(q: _CoordRequests): _CoordReqConfirm =>
    q.phase = _CoordReqConfirming
    _CoordReqConfirm(_CoordConfirm(q.active_epoch, q.sequence, q.count))

primitive _CoordReqConfirming
  is ( _CoordReqUnconfirmed
    & _CoordReqNoReject
    & _CoordReqNoWork
    & _CoordReqNoTick
    & _CoordReqNoAccept
    & _CoordReqNoRead )
  fun sent(q: _CoordRequests): _CoordRequestAction =>
    q.phase = _CoordReqSentConfirm
    _CoordReqClosePeer

primitive _CoordReqSentConfirm
  is ( _CoordReqNoReject
    & _CoordReqNoWork
    & _CoordReqNoTick
    & _CoordReqNoAccept
    & _CoordReqNoRead
    & _CoordReqNoSent )
  fun confirmed(): Bool => true

class val _CoordReqPendingReject
  is ( _CoordReqUnconfirmed
    & _CoordReqNoWork
    & _CoordReqNoTick
    & _CoordReqNoAccept
    & _CoordReqNoRead )
  let _reason: String
  let _wire_reason: String

  new val create(reason': String, wire_reason': String) =>
    _reason = reason'
    _wire_reason = wire_reason'

  fun reject_reason(): (String | None) => _reason

  fun sent(q: _CoordRequests): _CoordRequestAction =>
    q.phase = _CoordReqOfferReject(_reason)
    _CoordReqSchedule(_CoordReject(_wire_reason))

class val _CoordReqOfferReject
  is ( _CoordReqUnconfirmed
    & _CoordReqNoWork
    & _CoordReqNoTick
    & _CoordReqNoRead
    & _CoordReqNoSent )
  let _reason: String

  new val create(reason': String) => _reason = reason'

  fun reject_reason(): (String | None) => _reason
  fun accepted(q: _CoordRequests) => q.phase = _CoordReqRejecting(_reason)

class val _CoordReqRejecting
  is ( _CoordReqUnconfirmed
    & _CoordReqNoWork
    & _CoordReqNoTick
    & _CoordReqNoAccept
    & _CoordReqNoRead )
  let _reason: String

  new val create(reason': String) => _reason = reason'

  fun reject_reason(): (String | None) => _reason

  fun sent(q: _CoordRequests): _CoordRequestAction =>
    q.phase = _CoordReqSentReject(_reason)
    _CoordReqCloseAfterReject(_reason)

class val _CoordReqSentReject
  is ( _CoordReqUnconfirmed
    & _CoordReqNoWork
    & _CoordReqNoTick
    & _CoordReqNoAccept
    & _CoordReqNoRead
    & _CoordReqNoSent )
  let _reason: String

  new val create(reason': String) => _reason = reason'

  fun reject_reason(): (String | None) => _reason

primitive _CoordReqFailed
  is ( _CoordReqUnconfirmed
    & _CoordReqNoReject
    & _CoordReqNoWork
    & _CoordReqNoTick
    & _CoordReqNoAccept
    & _CoordReqNoRead
    & _CoordReqNoSent )
