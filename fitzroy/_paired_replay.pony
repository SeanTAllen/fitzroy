class _PairedReplay
  let _port: _InputPort
  let _stream: String
  let _every: U64
  var _turn: _InputTurn
  var _saved: U64
  var _pending: (_ReplayWaitRecord | _ReplayWaitCommit | None) = None
  var _retired: Bool = false

  new create(port: _InputPort, stream: String, every: U64, turn: _InputTurn) =>
    _port = port
    _stream = stream
    _every = every
    _turn = turn
    _saved = turn.position

  fun stream_id(): String => _stream
  fun completed(): U64 => _turn.position
  fun has_unsaved_work(): Bool => completed() > _saved
  fun driver_pending(): Bool => false

  fun should_checkpoint(): Bool =>
    has_unsaved_work() and ((completed() - _saved) >= _every)

  fun ref ready() => _port.ready()

  fun ref driver_start(payload: _Bytes): (_ReplayWaitRecord | String) =>
    if _retired or (_pending isnt None) then return _invalid() end
    _pending = _ReplayWaitRecord
    _port.record(_turn, payload)
    _ReplayWaitRecord

  fun ref driver_resume(): String => _invalid()

  fun ref start_checkpoint(): (_ReplayWaitCommit | String) =>
    if _retired or (_pending isnt None) or (not has_unsaved_work()) then
      return _invalid()
    end
    _pending = _ReplayWaitCommit
    _port.checkpoint(_turn)
    _ReplayWaitCommit

  // Both continuations can dispatch buffered input before they return.
  // Install the next grant before either call.
  fun ref accept(
    ctx: _ReplayContext,
    phase: _ReplayPhase,
    old: _InputTurn,
    next: _InputTurn,
    action: (_ReplayWaitRecord | _ReplayWaitCommit))
  =>
    if _retired or (old isnt _turn) then return end
    if (next isnt old) and (_pending is action) then
      match (phase, action)
      | (_ReplayWaitingSink, _ReplayWaitRecord)
        if (old.position < U64.max_value()) and
          (next.position == (old.position + 1)) =>
        _pending = None
        _turn = next
        _ReplayWaitingSink.credited(ctx)
        return
      | (let c: _ReplayCommittingDownstream, _ReplayWaitCommit)
        if next.position == old.position =>
        _pending = None
        _turn = next
        _saved = next.position
        _ReplayOps.send_ack(ctx, _saved, c.ending)
        return
      end
    end
    _ReplayOps.fail(ctx, _invalid())

  fun driver_close(): (String | None) =>
    if (_pending isnt None) or has_unsaved_work() then _invalid() end

  fun ref finish(ctx: _ReplayContext) =>
    if _retired then return end
    _retired = true
    ctx.set_phase(_ReplayClosed)
    _port.settled(_turn)

  fun ref stop(
    ctx: _ReplayContext,
    phase: _ReplayPhase,
    attached: Bool,
    reason: (String | None))
  =>
    if _retired then return end
    _retired = true
    _ReplayOps.retire(ctx, phase, attached)
    match reason
    | let err: String => _port.settled(err)
    else _port.settled("input / cancelled")
    end

  fun _invalid(): String => "input / unexpected connector reply"
