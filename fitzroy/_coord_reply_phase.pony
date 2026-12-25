class val _CoordRepValidate
  let msg: _RecoverMsg

  new val create(msg': _RecoverMsg) => msg = msg'

class val _CoordRepSend
  let control: _CoordControl

  new val create(control': _CoordControl) => control = control'

class val _CoordRepReplace
  let control: _CoordControl

  new val create(control': _CoordControl) => control = control'

class val _CoordRepSchedule
  let control: _CoordControl

  new val create(control': _CoordControl) => control = control'

class val _CoordRepPrepare
  let cp_id: U64
  let position: U64

  new val create(cp_id': U64, position': U64) =>
    cp_id = cp_id'
    position = position'

class val _CoordRepCommit
  let cp_id: U64

  new val create(cp_id': U64) => cp_id = cp_id'

class val _CoordRepRemoteReject
  let reason: String

  new val create(reason': String) => reason = reason'

class val _CoordRepCloseAfterReject
  let reason: String

  new val create(reason': String) => reason = reason'

primitive _CoordRepPeerBusy
primitive _CoordRepSilence
primitive _CoordRepOpenSink
primitive _CoordRepStarted
primitive _CoordRepEnd
primitive _CoordRepWaitConfirm
primitive _CoordRepClosePeer

type _CoordReplyAction is
  ( _CoordRepValidate
  | _CoordRepSend
  | _CoordRepReplace
  | _CoordRepSchedule
  | _CoordRepPrepare
  | _CoordRepCommit
  | _CoordRepRemoteReject
  | _CoordRepCloseAfterReject
  | _CoordRepPeerBusy
  | _CoordRepSilence
  | _CoordRepOpenSink
  | _CoordRepStarted
  | _CoordRepEnd
  | _CoordRepWaitConfirm
  | _CoordRepClosePeer
  | None )

class _CoordReplies
  var phase: _CoordReplyPhase = _CoordRepWaitRecover
  embed exchange: _Exchange = _Exchange
  embed counts: _Counts
  var active_epoch: U64 = 0
  var count: U64 = 0
  var last_cp_id: U64 = 0
  var last_saved_pos: U64 = 0

  new create(strict: Bool) => counts = _Counts(strict)

  fun confirmed(): Bool => phase.confirmed()
  fun reject_reason(): (String | None) => phase.reject_reason()
  fun readable(): Bool => phase.readable() and (not exchange.answered())

  fun defer_drain(): Bool => phase.defer_drain() and exchange.answered()

  fun ref received(message: _CoordMessage): (_CoordReplyAction | _CoordData) ?
  =>
    phase.received(this, message)?

  fun ref accepted() => phase.accepted(this)
  fun ref sent(): _CoordReplyAction ? => phase.sent(this)?
  fun ref tick(idle: Bool): _CoordReplyAction ? => phase.tick(this, idle)?

  fun ref start_recovery() ? => phase.start_recovery(this)?

  fun ref reject(reason: String, link: _WriteStatus): _CoordReplyAction ? =>
    phase.reject(this, reason, link)?

  fun ref restored(): _CoordReplyAction ? => phase.restored(this)?

  fun ref connected(link: _WriteStatus): _CoordReplyAction ? =>
    phase.connected(this, link)?

  fun ref completed(seq: U64, frame: U64, link: _WriteStatus)
    : _CoordReplyAction ?
  =>
    phase.completed(this, seq, frame, link)?

  fun ref prepared(cp_id: U64, digest: _Bytes, link: _WriteStatus)
    : _CoordReplyAction ?
  =>
    phase.prepared(this, cp_id, digest, link)?

  fun ref committed(cp_id: U64, link: _WriteStatus): _CoordReplyAction ? =>
    phase.committed(this, cp_id, link)?

  fun ref drained(idle: Bool): _CoordReplyAction ? =>
    phase.drained(this, idle)?

  fun ref _reset_counts(base_frame: U64) => counts.reset(base_frame)

trait val _CoordRepUnconfirmed is _CoordReplyPhase
  fun confirmed(): Bool => false

trait val _CoordRepNoReject is _CoordReplyPhase
  fun reject_reason(): (String | None) => None

trait val _CoordRepNoWork is _CoordReplyPhase
  fun start_recovery(r: _CoordReplies) ? => error

  fun reject(r: _CoordReplies, reason: String, link: _WriteStatus)
    : _CoordReplyAction ?
  =>
    error

  fun restored(r: _CoordReplies): _CoordReplyAction ? => error

  fun connected(r: _CoordReplies, link: _WriteStatus): _CoordReplyAction ? =>
    error

  fun completed(r: _CoordReplies, seq: U64, frame: U64, link: _WriteStatus)
    : _CoordReplyAction ?
  =>
    error

  fun prepared(
    r: _CoordReplies,
    cp_id: U64,
    digest: _Bytes,
    link: _WriteStatus)
    : _CoordReplyAction ?
  =>
    error

  fun committed(r: _CoordReplies, cp_id: U64, link: _WriteStatus)
    : _CoordReplyAction ?
  =>
    error

  fun drained(r: _CoordReplies, idle: Bool): _CoordReplyAction ? => error

trait val _CoordRepNoTick is _CoordReplyPhase
  fun tick(r: _CoordReplies, idle: Bool): _CoordReplyAction ? => error

trait val _CoordRepNoAccept is _CoordReplyPhase
  fun accepted(r: _CoordReplies) => None

trait val _CoordRepNoDefer is _CoordReplyPhase
  fun defer_drain(): Bool => false

trait val _CoordRepNoRead is _CoordRepNoDefer
  fun readable(): Bool => false

  fun received(r: _CoordReplies, message: _CoordMessage)
    : (_CoordReplyAction | _CoordData) ?
  =>
    error

trait val _CoordRepNoSent is _CoordReplyPhase
  fun sent(r: _CoordReplies): _CoordReplyAction ? => error

trait val _CoordRepExpect
  is ( _CoordRepUnconfirmed
    & _CoordRepNoReject
    & _CoordRepNoWork
    & _CoordRepNoTick
    & _CoordRepNoAccept )
  fun readable(): Bool => true

trait val _CoordReplyPhase
  fun confirmed(): Bool
  fun reject_reason(): (String | None)
  fun readable(): Bool
  fun defer_drain(): Bool

  fun received(r: _CoordReplies, message: _CoordMessage)
    : (_CoordReplyAction | _CoordData) ?

  fun accepted(r: _CoordReplies)
  fun sent(r: _CoordReplies): _CoordReplyAction ?
  fun tick(r: _CoordReplies, idle: Bool): _CoordReplyAction ?
  fun start_recovery(r: _CoordReplies) ?

  fun reject(r: _CoordReplies, reason: String, link: _WriteStatus)
    : _CoordReplyAction ?

  fun restored(r: _CoordReplies): _CoordReplyAction ?
  fun connected(r: _CoordReplies, link: _WriteStatus): _CoordReplyAction ?

  fun completed(r: _CoordReplies, seq: U64, frame: U64, link: _WriteStatus)
    : _CoordReplyAction ?

  fun prepared(
    r: _CoordReplies,
    cp_id: U64,
    digest: _Bytes,
    link: _WriteStatus)
    : _CoordReplyAction ?

  fun committed(r: _CoordReplies, cp_id: U64, link: _WriteStatus)
    : _CoordReplyAction ?

  fun drained(r: _CoordReplies, idle: Bool): _CoordReplyAction ?

primitive _CoordRepRejectOps
  fun start(r: _CoordReplies, reason: String, link: _WriteStatus)
    : _CoordReplyAction ?
  =>
    let wire_reason = _CoordSignals.wire_reject_reason(reason)?
    if link.refused() then
      r.phase = _CoordRepOfferReject(reason)
      _CoordRepReplace(_CoordReject(wire_reason))
    elseif link.idle() then
      r.phase = _CoordRepOfferReject(reason)
      _CoordRepSend(_CoordReject(wire_reason))
    else
      r.phase = _CoordRepPendingReject(reason, wire_reason)
      None
    end

primitive _CoordRepWaitRecover is (_CoordRepExpect & _CoordRepNoDefer)
  fun received(r: _CoordReplies, message: _CoordMessage)
    : (_CoordReplyAction | _CoordData) ?
  =>
    match message
    | let rj: _CoordReject =>
      if r.exchange.answered() then error end
      r.phase = _CoordRepFailed
      _CoordRepRemoteReject(rj.reason)
    | let b: _CoordBusy if (b.epoch == 0) and (b.sequence == 0) =>
      if r.exchange.answered() then error end
      _CoordRepPeerBusy
    | let rv: _CoordRecover =>
      if r.exchange.answer()? then
        r.phase = _CoordRepValidating(rv.msg)
        _CoordRepValidate(rv.msg)
      else
        r.phase = _CoordRepWaitHelloSent(rv.msg)
        None
      end
    else error
    end

  fun sent(r: _CoordReplies): _CoordReplyAction =>
    if r.exchange.sent() then
      _Unreachable()
      None
    else
      _CoordRepSilence
    end

class val _CoordRepWaitHelloSent
  is ( _CoordRepUnconfirmed
    & _CoordRepNoReject
    & _CoordRepNoWork
    & _CoordRepNoTick
    & _CoordRepNoAccept
    & _CoordRepNoRead )
  let _msg: _RecoverMsg

  new val create(msg': _RecoverMsg) => _msg = msg'

  fun sent(r: _CoordReplies): _CoordReplyAction ? =>
    if not r.exchange.sent() then error end
    r.phase = _CoordRepValidating(_msg)
    _CoordRepValidate(_msg)

class val _CoordRepValidating
  is ( _CoordRepUnconfirmed
    & _CoordRepNoReject
    & _CoordRepNoTick
    & _CoordRepNoAccept
    & _CoordRepNoRead
    & _CoordRepNoSent )
  let _msg: _RecoverMsg

  new val create(msg': _RecoverMsg) => _msg = msg'

  fun start_recovery(r: _CoordReplies) ? =>
    if not _msg.valid() then error end
    (let target_cp_id, let target_pos) = _msg.target()
    r.active_epoch = _msg.active_epoch
    r.last_cp_id = target_cp_id
    r.last_saved_pos = target_pos
    r._reset_counts(target_pos)
    r.phase = _CoordRepRestoring

  fun reject(r: _CoordReplies, reason: String, link: _WriteStatus)
    : _CoordReplyAction ?
  =>
    _CoordRepRejectOps.start(r, reason, link)?

  fun restored(r: _CoordReplies): _CoordReplyAction ? => error

  fun connected(r: _CoordReplies, link: _WriteStatus): _CoordReplyAction ? =>
    error

  fun completed(r: _CoordReplies, seq: U64, frame: U64, link: _WriteStatus)
    : _CoordReplyAction ?
  =>
    error

  fun prepared(
    r: _CoordReplies,
    cp_id: U64,
    digest: _Bytes,
    link: _WriteStatus)
    : _CoordReplyAction ?
  =>
    error

  fun committed(r: _CoordReplies, cp_id: U64, link: _WriteStatus)
    : _CoordReplyAction ?
  =>
    error

  fun drained(r: _CoordReplies, idle: Bool): _CoordReplyAction ? => error

primitive _CoordRepRestoring
  is ( _CoordRepUnconfirmed
    & _CoordRepNoReject
    & _CoordRepNoAccept
    & _CoordRepNoRead )
  fun sent(r: _CoordReplies): _CoordReplyAction => None

  fun tick(r: _CoordReplies, idle: Bool): _CoordReplyAction =>
    if idle then _CoordRepSend(_CoordBusy(r.active_epoch, 0)) end

  fun start_recovery(r: _CoordReplies) ? => error

  fun reject(r: _CoordReplies, reason: String, link: _WriteStatus)
    : _CoordReplyAction ?
  =>
    _CoordRepRejectOps.start(r, reason, link)?

  fun restored(r: _CoordReplies): _CoordReplyAction =>
    r.phase = _CoordRepOpeningSink
    _CoordRepOpenSink

  fun connected(r: _CoordReplies, link: _WriteStatus): _CoordReplyAction ? =>
    error

  fun completed(r: _CoordReplies, seq: U64, frame: U64, link: _WriteStatus)
    : _CoordReplyAction ?
  =>
    error

  fun prepared(
    r: _CoordReplies,
    cp_id: U64,
    digest: _Bytes,
    link: _WriteStatus)
    : _CoordReplyAction ?
  =>
    error

  fun committed(r: _CoordReplies, cp_id: U64, link: _WriteStatus)
    : _CoordReplyAction ?
  =>
    error

  fun drained(r: _CoordReplies, idle: Bool): _CoordReplyAction ? => error

primitive _CoordRepOpeningSink
  is ( _CoordRepUnconfirmed
    & _CoordRepNoReject
    & _CoordRepNoAccept
    & _CoordRepNoRead )
  fun sent(r: _CoordReplies): _CoordReplyAction => None

  fun tick(r: _CoordReplies, idle: Bool): _CoordReplyAction =>
    if idle then _CoordRepSend(_CoordBusy(r.active_epoch, 0)) end

  fun start_recovery(r: _CoordReplies) ? => error

  fun reject(r: _CoordReplies, reason: String, link: _WriteStatus)
    : _CoordReplyAction ?
  =>
    error

  fun restored(r: _CoordReplies): _CoordReplyAction ? => error

  fun connected(r: _CoordReplies, link: _WriteStatus): _CoordReplyAction =>
    if link.refused() then
      r.phase = _CoordRepOfferReady
      _CoordRepReplace(_CoordReady(r.active_epoch))
    elseif link.idle() then
      r.phase = _CoordRepOfferReady
      _CoordRepSend(_CoordReady(r.active_epoch))
    else
      r.phase = _CoordRepPendingReady
      None
    end

  fun completed(r: _CoordReplies, seq: U64, frame: U64, link: _WriteStatus)
    : _CoordReplyAction ?
  =>
    error

  fun prepared(
    r: _CoordReplies,
    cp_id: U64,
    digest: _Bytes,
    link: _WriteStatus)
    : _CoordReplyAction ?
  =>
    error

  fun committed(r: _CoordReplies, cp_id: U64, link: _WriteStatus)
    : _CoordReplyAction ?
  =>
    error

  fun drained(r: _CoordReplies, idle: Bool): _CoordReplyAction ? => error

primitive _CoordRepPendingReady
  is ( _CoordRepUnconfirmed
    & _CoordRepNoReject
    & _CoordRepNoWork
    & _CoordRepNoTick
    & _CoordRepNoAccept
    & _CoordRepNoRead )
  fun sent(r: _CoordReplies): _CoordReplyAction =>
    r.phase = _CoordRepOfferReady
    _CoordRepSchedule(_CoordReady(r.active_epoch))

primitive _CoordRepOfferReady
  is ( _CoordRepUnconfirmed
    & _CoordRepNoReject
    & _CoordRepNoWork
    & _CoordRepNoTick
    & _CoordRepNoRead
    & _CoordRepNoSent )
  fun accepted(r: _CoordReplies) => r.phase = _CoordRepWaitStart

primitive _CoordRepWaitStart is _CoordRepExpect
  fun defer_drain(): Bool => true

  fun received(r: _CoordReplies, message: _CoordMessage)
    : (_CoordReplyAction | _CoordData) ?
  =>
    match message
    | let s: _CoordStarted if s.epoch == r.active_epoch =>
      if r.exchange.answer()? then _start(r) end
    else error
    end

  fun sent(r: _CoordReplies): _CoordReplyAction =>
    if r.exchange.sent() then _start(r) end

  fun _start(r: _CoordReplies): _CoordRepStarted =>
    r.phase = _CoordRepServing
    _CoordRepStarted

primitive _CoordRepServing is (_CoordRepExpect & _CoordRepNoDefer)
  fun sent(r: _CoordReplies): _CoordReplyAction => None

  fun received(r: _CoordReplies, message: _CoordMessage)
    : (_CoordReplyAction | _CoordData) ?
  =>
    match message
    | _CoordData =>
      r.counts.advance()?
      r.phase = _CoordRepProcessing
      _CoordData
    | let pr: _CoordPrepare if pr.epoch == r.active_epoch =>
      let expected_cp = r.last_cp_id +? 1
      if (pr.cp_id != expected_cp) or (pr.position <= r.last_saved_pos) or
        (not r.counts.valid(r.counts.sequence, pr.position))
      then
        error
      end
      r.phase = _CoordRepPreparing(pr.cp_id, pr.position)
      _CoordRepPrepare(pr.cp_id, pr.position)
    | let e: _CoordEnd if e.epoch == r.active_epoch =>
      if (e.count < r.last_saved_pos) or
        (not r.counts.valid(e.sequence, e.count))
      then
        error
      end
      r.count = e.count
      r.phase = _CoordRepFlushSink
      _CoordRepEnd
    else error
    end

primitive _CoordRepProcessing
  is ( _CoordRepUnconfirmed
    & _CoordRepNoReject
    & _CoordRepNoAccept
    & _CoordRepNoRead )
  fun sent(r: _CoordReplies): _CoordReplyAction => None

  fun tick(r: _CoordReplies, idle: Bool): _CoordReplyAction =>
    if idle then _CoordRepSend(_CoordBusy(r.active_epoch, r.counts.sequence))
    end

  fun start_recovery(r: _CoordReplies) ? => error

  fun reject(r: _CoordReplies, reason: String, link: _WriteStatus)
    : _CoordReplyAction ?
  =>
    error

  fun restored(r: _CoordReplies): _CoordReplyAction ? => error

  fun connected(r: _CoordReplies, link: _WriteStatus): _CoordReplyAction ? =>
    error

  fun completed(r: _CoordReplies, seq: U64, frame: U64, link: _WriteStatus)
    : _CoordReplyAction ?
  =>
    if frame <= r.last_saved_pos then error end
    r.counts.complete(seq, frame)?
    if link.refused() then
      r.phase = _CoordRepOfferCredit
      _CoordRepReplace(_CoordCredit(r.active_epoch, seq))
    elseif link.idle() then
      r.phase = _CoordRepOfferCredit
      _CoordRepSend(_CoordCredit(r.active_epoch, seq))
    else
      r.phase = _CoordRepPendingCredit
      None
    end

  fun prepared(
    r: _CoordReplies,
    cp_id: U64,
    digest: _Bytes,
    link: _WriteStatus)
    : _CoordReplyAction ?
  =>
    error

  fun committed(r: _CoordReplies, cp_id: U64, link: _WriteStatus)
    : _CoordReplyAction ?
  =>
    error

  fun drained(r: _CoordReplies, idle: Bool): _CoordReplyAction ? => error

primitive _CoordRepPendingCredit
  is ( _CoordRepUnconfirmed
    & _CoordRepNoReject
    & _CoordRepNoWork
    & _CoordRepNoTick
    & _CoordRepNoAccept
    & _CoordRepNoRead )
  fun sent(r: _CoordReplies): _CoordReplyAction =>
    r.phase = _CoordRepOfferCredit
    _CoordRepSchedule(_CoordCredit(r.active_epoch, r.counts.sequence))

primitive _CoordRepOfferCredit
  is ( _CoordRepUnconfirmed
    & _CoordRepNoReject
    & _CoordRepNoWork
    & _CoordRepNoTick
    & _CoordRepNoRead
    & _CoordRepNoSent )
  fun accepted(r: _CoordReplies) => r.phase = _CoordRepServing

class val _CoordRepPreparing
  is ( _CoordRepUnconfirmed
    & _CoordRepNoReject
    & _CoordRepNoAccept
    & _CoordRepNoRead )
  let _cp_id: U64
  let _pos: U64

  new val create(cp_id': U64, pos': U64) =>
    _cp_id = cp_id'
    _pos = pos'

  fun sent(r: _CoordReplies): _CoordReplyAction => None

  fun tick(r: _CoordReplies, idle: Bool): _CoordReplyAction =>
    if idle then _CoordRepSend(_CoordBusy(r.active_epoch, 0)) end

  fun start_recovery(r: _CoordReplies) ? => error

  fun reject(r: _CoordReplies, reason: String, link: _WriteStatus)
    : _CoordReplyAction ?
  =>
    error

  fun restored(r: _CoordReplies): _CoordReplyAction ? => error

  fun connected(r: _CoordReplies, link: _WriteStatus): _CoordReplyAction ? =>
    error

  fun completed(r: _CoordReplies, seq: U64, frame: U64, link: _WriteStatus)
    : _CoordReplyAction ?
  =>
    error

  fun prepared(
    r: _CoordReplies,
    cp_id: U64,
    digest: _Bytes,
    link: _WriteStatus)
    : _CoordReplyAction ?
  =>
    if (cp_id != _cp_id) or (digest.size() != 32) then error end
    if link.refused() then
      r.phase = _CoordRepOfferPrepared(_cp_id, _pos)
      _CoordRepReplace(_CoordPrepared(r.active_epoch, _cp_id, digest))
    elseif link.idle() then
      r.phase = _CoordRepOfferPrepared(_cp_id, _pos)
      _CoordRepSend(_CoordPrepared(r.active_epoch, _cp_id, digest))
    else
      r.phase = _CoordRepPendingPrepared(_cp_id, _pos, digest)
      None
    end

  fun committed(r: _CoordReplies, cp_id: U64, link: _WriteStatus)
    : _CoordReplyAction ?
  =>
    error

  fun drained(r: _CoordReplies, idle: Bool): _CoordReplyAction ? => error

class val _CoordRepPendingPrepared
  is ( _CoordRepUnconfirmed
    & _CoordRepNoReject
    & _CoordRepNoWork
    & _CoordRepNoTick
    & _CoordRepNoAccept
    & _CoordRepNoRead )
  let _cp_id: U64
  let _pos: U64
  let _digest: _Bytes

  new val create(cp_id': U64, pos': U64, digest': _Bytes) =>
    _cp_id = cp_id'
    _pos = pos'
    _digest = digest'

  fun sent(r: _CoordReplies): _CoordReplyAction =>
    r.phase = _CoordRepOfferPrepared(_cp_id, _pos)
    _CoordRepSchedule(_CoordPrepared(r.active_epoch, _cp_id, _digest))

class val _CoordRepOfferPrepared
  is ( _CoordRepUnconfirmed
    & _CoordRepNoReject
    & _CoordRepNoWork
    & _CoordRepNoTick
    & _CoordRepNoRead
    & _CoordRepNoSent )
  let _cp_id: U64
  let _pos: U64

  new val create(cp_id': U64, pos': U64) =>
    _cp_id = cp_id'
    _pos = pos'

  fun accepted(r: _CoordReplies) => r.phase = _CoordRepWaitCommit(_cp_id, _pos)

class val _CoordRepWaitCommit is (_CoordRepExpect & _CoordRepNoDefer)
  let _cp_id: U64
  let _pos: U64

  new val create(cp_id': U64, pos': U64) =>
    _cp_id = cp_id'
    _pos = pos'

  fun received(r: _CoordReplies, message: _CoordMessage)
    : (_CoordReplyAction | _CoordData) ?
  =>
    match message
    | let b: _CoordBusy if (b.epoch == r.active_epoch) and (b.sequence == 0) =>
      if r.exchange.answered() then error end
      _CoordRepSilence
    | let cm: _CoordCommit
      if (cm.epoch == r.active_epoch) and (cm.cp_id == _cp_id)
    =>
      if r.exchange.answer()? then _commit(r) end
    else error
    end

  fun sent(r: _CoordReplies): _CoordReplyAction =>
    if r.exchange.sent() then _commit(r) else _CoordRepSilence end

  fun _commit(r: _CoordReplies): _CoordRepCommit =>
    r.phase = _CoordRepCommitting(_cp_id, _pos)
    _CoordRepCommit(_cp_id)

class val _CoordRepCommitting
  is ( _CoordRepUnconfirmed
    & _CoordRepNoReject
    & _CoordRepNoAccept
    & _CoordRepNoRead )
  let _cp_id: U64
  let _pos: U64

  new val create(cp_id': U64, pos': U64) =>
    _cp_id = cp_id'
    _pos = pos'

  fun sent(r: _CoordReplies): _CoordReplyAction => None

  fun tick(r: _CoordReplies, idle: Bool): _CoordReplyAction =>
    if idle then _CoordRepSend(_CoordBusy(r.active_epoch, 0)) end

  fun start_recovery(r: _CoordReplies) ? => error

  fun reject(r: _CoordReplies, reason: String, link: _WriteStatus)
    : _CoordReplyAction ?
  =>
    error

  fun restored(r: _CoordReplies): _CoordReplyAction ? => error

  fun connected(r: _CoordReplies, link: _WriteStatus): _CoordReplyAction ? =>
    error

  fun completed(r: _CoordReplies, seq: U64, frame: U64, link: _WriteStatus)
    : _CoordReplyAction ?
  =>
    error

  fun prepared(
    r: _CoordReplies,
    cp_id: U64,
    digest: _Bytes,
    link: _WriteStatus)
    : _CoordReplyAction ?
  =>
    error

  fun committed(r: _CoordReplies, cp_id: U64, link: _WriteStatus)
    : _CoordReplyAction ?
  =>
    if cp_id != _cp_id then error end
    r.last_cp_id = _cp_id
    r.last_saved_pos = _pos
    if link.refused() then
      r.phase = _CoordRepOfferCommitted
      _CoordRepReplace(_CoordCommitted(r.active_epoch, _cp_id))
    elseif link.idle() then
      r.phase = _CoordRepOfferCommitted
      _CoordRepSend(_CoordCommitted(r.active_epoch, _cp_id))
    else
      r.phase = _CoordRepPendingCommitted(_cp_id)
      None
    end

  fun drained(r: _CoordReplies, idle: Bool): _CoordReplyAction ? => error

class val _CoordRepPendingCommitted
  is ( _CoordRepUnconfirmed
    & _CoordRepNoReject
    & _CoordRepNoWork
    & _CoordRepNoTick
    & _CoordRepNoAccept
    & _CoordRepNoRead )
  let _cp_id: U64

  new val create(cp_id': U64) => _cp_id = cp_id'

  fun sent(r: _CoordReplies): _CoordReplyAction =>
    r.phase = _CoordRepOfferCommitted
    _CoordRepSchedule(_CoordCommitted(r.active_epoch, _cp_id))

primitive _CoordRepOfferCommitted
  is ( _CoordRepUnconfirmed
    & _CoordRepNoReject
    & _CoordRepNoWork
    & _CoordRepNoTick
    & _CoordRepNoRead
    & _CoordRepNoSent )
  fun accepted(r: _CoordReplies) => r.phase = _CoordRepServing

primitive _CoordRepFlushSink
  is ( _CoordRepUnconfirmed
    & _CoordRepNoReject
    & _CoordRepNoTick
    & _CoordRepNoAccept
    & _CoordRepNoRead )
  fun sent(r: _CoordReplies): _CoordReplyAction => None
  fun start_recovery(r: _CoordReplies) ? => error

  fun reject(r: _CoordReplies, reason: String, link: _WriteStatus)
    : _CoordReplyAction ?
  =>
    error

  fun restored(r: _CoordReplies): _CoordReplyAction ? => error

  fun connected(r: _CoordReplies, link: _WriteStatus): _CoordReplyAction ? =>
    error

  fun completed(r: _CoordReplies, seq: U64, frame: U64, link: _WriteStatus)
    : _CoordReplyAction ?
  =>
    error

  fun prepared(
    r: _CoordReplies,
    cp_id: U64,
    digest: _Bytes,
    link: _WriteStatus)
    : _CoordReplyAction ?
  =>
    error

  fun committed(r: _CoordReplies, cp_id: U64, link: _WriteStatus)
    : _CoordReplyAction ?
  =>
    error

  fun drained(r: _CoordReplies, idle: Bool): _CoordReplyAction =>
    if idle then
      r.phase = _CoordRepOfferDrained
      _CoordRepSend(_CoordDrained(r.active_epoch, r.counts.sequence, r.count))
    else
      r.phase = _CoordRepPendingDrained
      None
    end

primitive _CoordRepPendingDrained
  is ( _CoordRepUnconfirmed
    & _CoordRepNoReject
    & _CoordRepNoWork
    & _CoordRepNoTick
    & _CoordRepNoAccept
    & _CoordRepNoRead )
  fun sent(r: _CoordReplies): _CoordReplyAction =>
    r.phase = _CoordRepOfferDrained
    _CoordRepSchedule(
      _CoordDrained(r.active_epoch, r.counts.sequence, r.count))

primitive _CoordRepOfferDrained
  is ( _CoordRepUnconfirmed
    & _CoordRepNoReject
    & _CoordRepNoWork
    & _CoordRepNoTick
    & _CoordRepNoRead
    & _CoordRepNoSent )
  fun accepted(r: _CoordReplies) => r.phase = _CoordRepConfirmWait

primitive _CoordRepConfirmWait is (_CoordRepExpect & _CoordRepNoDefer)
  fun received(r: _CoordReplies, message: _CoordMessage)
    : (_CoordReplyAction | _CoordData) ?
  =>
    match message
    | let cf: _CoordConfirm
      if (cf.epoch == r.active_epoch) and (cf.sequence == r.counts.sequence) and
        (cf.count == r.count)
    =>
      if r.exchange.answer()? then _close(r) end
    else error
    end

  fun sent(r: _CoordReplies): _CoordReplyAction =>
    if r.exchange.sent() then _close(r) else _CoordRepWaitConfirm end

  fun _close(r: _CoordReplies): _CoordRepClosePeer =>
    r.phase = _CoordRepGotConfirm
    _CoordRepClosePeer

primitive _CoordRepGotConfirm
  is ( _CoordRepNoReject
    & _CoordRepNoWork
    & _CoordRepNoTick
    & _CoordRepNoAccept
    & _CoordRepNoRead
    & _CoordRepNoSent )
  fun confirmed(): Bool => true

class val _CoordRepPendingReject
  is ( _CoordRepUnconfirmed
    & _CoordRepNoWork
    & _CoordRepNoTick
    & _CoordRepNoAccept
    & _CoordRepNoRead )
  let _reason: String
  let _wire_reason: String

  new val create(reason': String, wire_reason': String) =>
    _reason = reason'
    _wire_reason = wire_reason'

  fun reject_reason(): (String | None) => _reason

  fun sent(r: _CoordReplies): _CoordReplyAction =>
    r.phase = _CoordRepOfferReject(_reason)
    _CoordRepSchedule(_CoordReject(_wire_reason))

class val _CoordRepOfferReject
  is ( _CoordRepUnconfirmed
    & _CoordRepNoWork
    & _CoordRepNoTick
    & _CoordRepNoRead
    & _CoordRepNoSent )
  let _reason: String

  new val create(reason': String) => _reason = reason'

  fun reject_reason(): (String | None) => _reason
  fun accepted(r: _CoordReplies) => r.phase = _CoordRepRejecting(_reason)

class val _CoordRepRejecting
  is ( _CoordRepUnconfirmed
    & _CoordRepNoWork
    & _CoordRepNoTick
    & _CoordRepNoAccept
    & _CoordRepNoRead )
  let _reason: String

  new val create(reason': String) => _reason = reason'

  fun reject_reason(): (String | None) => _reason

  fun sent(r: _CoordReplies): _CoordReplyAction =>
    r.phase = _CoordRepSentReject(_reason)
    _CoordRepCloseAfterReject(_reason)

class val _CoordRepSentReject
  is ( _CoordRepUnconfirmed
    & _CoordRepNoWork
    & _CoordRepNoTick
    & _CoordRepNoAccept
    & _CoordRepNoRead
    & _CoordRepNoSent )
  let _reason: String

  new val create(reason': String) => _reason = reason'

  fun reject_reason(): (String | None) => _reason

primitive _CoordRepFailed
  is ( _CoordRepUnconfirmed
    & _CoordRepNoReject
    & _CoordRepNoWork
    & _CoordRepNoTick
    & _CoordRepNoAccept
    & _CoordRepNoRead
    & _CoordRepNoSent )
