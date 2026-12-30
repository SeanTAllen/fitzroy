trait val _ReplayPhase
  fun on_started(ctx: _ReplayContext)
  fun on_start_failure(ctx: _ReplayContext)
  fun on_received(ctx: _ReplayContext, data: Array[U8] iso)
  fun on_send_accepted(ctx: _ReplayContext, id: USize)
  fun on_sent(ctx: _ReplayContext, id: USize)
  fun on_unthrottled(ctx: _ReplayContext)
  fun on_timer(ctx: _ReplayContext, id: USize)
  fun on_timer_failure(ctx: _ReplayContext)
  fun on_closed(ctx: _ReplayContext)
  fun start_reading(ctx: _ReplayContext)
  fun resume(ctx: _ReplayContext)
  fun written(ctx: _ReplayContext)
  fun step_checkpoint(ctx: _ReplayContext)
  fun downstream_prepared(ctx: _ReplayContext, cp_id: U64, digest: _Bytes)
  fun downstream_committed(ctx: _ReplayContext, cp_id: U64)
  fun release_store(ctx: _ReplayContext)
  fun dispose(ctx: _ReplayContext)

primitive _ReplayOps
  fun start_checkpoint(
    ctx: _ReplayContext,
    ending: Bool,
    acknowledge: Bool = true)
  =>
    ctx.cancel_deadline()
    match \exhaustive\ ctx.start_checkpoint()
    | None =>
      ctx.set_phase(_ReplayCheckpointing(ending, acknowledge))
      ctx.schedule_checkpoint_step()
    | _ReplayWaitCommit => ctx.set_phase(_ReplayCommittingDownstream(ending))
    | _ReplayWaitDownstream =>
      ctx.set_phase(_ReplayPreparingDownstream(ending))
    | _DriverBusy =>
      _Unreachable()
      fail(ctx, "checkpoint / write / driver busy")
    | let err: String =>
      fail(ctx, err)
    end

  fun checkpoint_received(
    ctx: _ReplayContext,
    ending: Bool,
    data: Array[U8] iso)
  =>
    if ending then
      if data.size() > 0 then
        fail(ctx, "input / unexpected data after end")
      end
    else
      ctx.receive_bytes(consume data)
    end

  fun checkpoint_closed(ctx: _ReplayContext, ending: Bool) =>
    if ending then
      fail(ctx, "checkpoint / source closed during final checkpoint")
    else
      fail(ctx, "input / source closed before end")
    end

  fun send_ack(ctx: _ReplayContext, pos: U64, ending: Bool) =>
    let bytes = _ReplayWire.encode_checkpointed(pos)
    ctx.set_phase(_ReplaySendingAck(ending))
    if not ctx.send_offer(bytes) then
      fail(ctx, "checkpoint / ack failed")
    end

  fun end_input(ctx: _ReplayContext) =>
    match \exhaustive\ ctx.flush_windows()
    | let reason: String => fail(ctx, reason)
    | true =>
      ctx.set_phase(_ReplayFlushing)
      ctx.schedule_resume()
    | false =>
      if ctx.has_unsaved_work() then start_checkpoint(ctx, true)
      else enter_ended(ctx)
      end
    end

  fun enter_ended(ctx: _ReplayContext) =>
    ctx.set_phase(_ReplayEnded)
    // Unmute before graceful close so TCPConnection does not fall back to
    // hard_close() and drop the close deadline or trailing-byte detection.
    ctx.unmute()
    if ctx.arm_deadline() then
      ctx.close_socket()
    else
      fail(ctx, "input / timer failed")
    end

  fun fail(ctx: _ReplayContext, reason: String) =>
    ctx.stop_replay(reason)

  fun dispose(ctx: _ReplayContext) => ctx.stop_replay(None)

  fun attached(ctx: _ReplayContext, phase: _ReplayPhase) =>
    if phase is _ReplayClosed then ctx.hard_close() end

  fun retire(ctx: _ReplayContext, phase: _ReplayPhase, attached': Bool) =>
    if phase is _ReplayClosed then return end
    ctx.set_phase(_ReplayClosed)
    if attached' then
      ctx.cancel_deadline()
      ctx.send_close()
      ctx.hard_close()
    end

  fun stop_session(ctx: _ReplayContext, reason: (String | None)) =>
    ctx.cancel_deadline()
    ctx.send_close()
    ctx.dispose_session()
    ctx.set_phase(_ReplayClosed)
    ctx.hard_close()
    match reason
    | let err: String => ctx.notify_failed(err)
    end

  fun progress(ctx: _ReplayContext, phase: _ReplayPhase, reply: _WorkerReply) =>
    match (phase, reply)
    | (_, let err: String) => fail(ctx, err)
    | (_ReplayFlushing, _WorkerPending)
    | (_ReplayFlushing, let _: _WorkerIdle) => ctx.schedule_resume()
    | (_ReplayWaitingSink, _WorkerPending)
    | (_ReplayWaitingSink, let _: _WorkerIdle) =>
      _ReplayWaitingSink.credited(ctx)
    | (let p: _ReplayPreparingDownstream, _StepProgress) =>
      p.prepared(ctx)
    | (let c: _ReplayCommittingDownstream, let r: _WorkerConfirmed) =>
      if r.terminal then enter_ended(ctx)
      else send_ack(ctx, r.position, c.ending)
      end
    else fail(ctx, "output / unexpected replay reply")
    end

primitive _ReplayConnecting is _ReplayPhase
  fun on_started(ctx: _ReplayContext) =>
    ctx.mute()
    let bytes =
      try _ReplayWire.encode_resume(ctx.completed(), ctx.stream_id())?
      else
        _ReplayOps.fail(ctx, "setup / invalid stream id")
        return
      end
    ctx.set_phase(_ReplayStarting)
    if not ctx.send_offer(bytes) then
      _ReplayOps.fail(ctx, "setup / write failed")
    end

  fun on_start_failure(ctx: _ReplayContext) =>
    _ReplayOps.fail(ctx, "setup / source connection failed")

  fun on_received(ctx: _ReplayContext, data: Array[U8] iso) =>
    ctx.receive_bytes(consume data)

  fun on_send_accepted(ctx: _ReplayContext, id: USize) => None
  fun on_sent(ctx: _ReplayContext, id: USize) => None
  fun on_unthrottled(ctx: _ReplayContext) => None
  fun on_timer(ctx: _ReplayContext, id: USize) => None
  fun on_timer_failure(ctx: _ReplayContext) => None

  fun on_closed(ctx: _ReplayContext) =>
    _ReplayOps.fail(ctx, "setup / source connection failed")

  fun start_reading(ctx: _ReplayContext) => None
  fun resume(ctx: _ReplayContext) => None
  fun written(ctx: _ReplayContext) => None
  fun step_checkpoint(ctx: _ReplayContext) => None
  fun downstream_prepared(ctx: _ReplayContext, cp: U64, d: _Bytes) => None
  fun downstream_committed(ctx: _ReplayContext, cp_id: U64) => None
  fun release_store(ctx: _ReplayContext) => None
  fun dispose(ctx: _ReplayContext) => _ReplayOps.dispose(ctx)

primitive _ReplayStarting is _ReplayPhase
  fun on_started(ctx: _ReplayContext) => None
  fun on_start_failure(ctx: _ReplayContext) => None

  fun on_received(ctx: _ReplayContext, data: Array[U8] iso) =>
    ctx.receive_bytes(consume data)

  fun on_send_accepted(ctx: _ReplayContext, id: USize) =>
    ctx.send_accepted(id)

  fun on_sent(ctx: _ReplayContext, id: USize) =>
    if ctx.send_sent(id) then
      ctx.set_phase(_ReplayAwaitingStart)
      ctx.notify_ready()
    end

  fun on_unthrottled(ctx: _ReplayContext) =>
    if not ctx.send_flush() then
      _ReplayOps.fail(ctx, "setup / write failed")
    end

  fun on_timer(ctx: _ReplayContext, id: USize) =>
    if ctx.deadline_fired(id) and ctx.send_expired() then
      _ReplayOps.fail(ctx, "setup / deadline exceeded")
    end

  fun on_timer_failure(ctx: _ReplayContext) =>
    _ReplayOps.fail(ctx, "setup / timer failed")

  fun on_closed(ctx: _ReplayContext) =>
    _ReplayOps.fail(ctx, "setup / source connection failed")

  fun start_reading(ctx: _ReplayContext) => None
  fun resume(ctx: _ReplayContext) => None
  fun written(ctx: _ReplayContext) => None
  fun step_checkpoint(ctx: _ReplayContext) => None
  fun downstream_prepared(ctx: _ReplayContext, cp: U64, d: _Bytes) => None
  fun downstream_committed(ctx: _ReplayContext, cp_id: U64) => None
  fun release_store(ctx: _ReplayContext) => None
  fun dispose(ctx: _ReplayContext) => _ReplayOps.dispose(ctx)

primitive _ReplayAwaitingStart is _ReplayPhase
  fun on_started(ctx: _ReplayContext) => None
  fun on_start_failure(ctx: _ReplayContext) => None

  fun on_received(ctx: _ReplayContext, data: Array[U8] iso) =>
    ctx.receive_bytes(consume data)

  fun on_send_accepted(ctx: _ReplayContext, id: USize) => None
  fun on_sent(ctx: _ReplayContext, id: USize) => None
  fun on_unthrottled(ctx: _ReplayContext) => None
  fun on_timer(ctx: _ReplayContext, id: USize) => None
  fun on_timer_failure(ctx: _ReplayContext) => None

  fun on_closed(ctx: _ReplayContext) =>
    _ReplayOps.fail(ctx, "setup / source connection failed")

  fun start_reading(ctx: _ReplayContext) =>
    // Drain any frames already buffered while muted before unmuting.
    ctx.set_phase(_ReplayReading)
    _ReplayReading.advance(ctx, false)

  fun resume(ctx: _ReplayContext) => None
  fun written(ctx: _ReplayContext) => None
  fun step_checkpoint(ctx: _ReplayContext) => None
  fun downstream_prepared(ctx: _ReplayContext, cp: U64, d: _Bytes) => None
  fun downstream_committed(ctx: _ReplayContext, cp_id: U64) => None
  fun release_store(ctx: _ReplayContext) => None
  fun dispose(ctx: _ReplayContext) => _ReplayOps.dispose(ctx)

primitive _ReplayReading is _ReplayPhase
  fun on_started(ctx: _ReplayContext) => None
  fun on_start_failure(ctx: _ReplayContext) => None

  fun on_received(ctx: _ReplayContext, data: Array[U8] iso) =>
    ctx.receive_bytes(consume data)
    advance(ctx, true)

  fun on_send_accepted(ctx: _ReplayContext, id: USize) => None
  fun on_sent(ctx: _ReplayContext, id: USize) => None
  fun on_unthrottled(ctx: _ReplayContext) => None

  fun on_timer(ctx: _ReplayContext, id: USize) =>
    if ctx.deadline_fired(id) then
      _ReplayOps.fail(ctx, "input / deadline exceeded")
    end

  fun on_timer_failure(ctx: _ReplayContext) =>
    _ReplayOps.fail(ctx, "input / timer failed")

  fun on_closed(ctx: _ReplayContext) =>
    _ReplayOps.fail(ctx, "input / source closed before end")

  fun start_reading(ctx: _ReplayContext) => None
  fun resume(ctx: _ReplayContext) => advance(ctx, false)
  fun written(ctx: _ReplayContext) => None
  fun step_checkpoint(ctx: _ReplayContext) => None
  fun downstream_prepared(ctx: _ReplayContext, cp: U64, d: _Bytes) => None
  fun downstream_committed(ctx: _ReplayContext, cp_id: U64) => None
  fun release_store(ctx: _ReplayContext) => None
  fun dispose(ctx: _ReplayContext) => _ReplayOps.dispose(ctx)

  fun advance(ctx: _ReplayContext, reading: Bool) =>
    if ctx.driver_pending() then
      _dispatch(ctx, ctx.driver_resume())
      return
    end
    match \exhaustive\ ctx.frames_next()
    | let payload: Array[U8] val =>
      if reading then ctx.mute() end
      ctx.cancel_deadline()
      match \exhaustive\ ctx.decode_inbound(payload)
      | let data: _ReplayData =>
        let done = ctx.completed()
        if done == U64.max_value() then
          _ReplayOps.fail(ctx, "input / record count overflow")
          return
        end
        if data.frame != (done + 1) then
          _ReplayOps.fail(ctx, "input / unexpected frame number")
          return
        end
        _dispatch(ctx, ctx.driver_start(data.body))
      | let finish: _ReplayEnd =>
        if finish.last_frame != ctx.completed() then
          _ReplayOps.fail(ctx, "input / end frame mismatch")
          return
        end
        if not ctx.frames_empty() then
          _ReplayOps.fail(ctx, "input / unexpected data after end")
          return
        end
        _ReplayOps.end_input(ctx)
      | let unavail: _ReplayUnavailable =>
        _ReplayOps.fail(
          ctx,
          "input / sender cannot resume from " + ctx.completed().string() +
            " (earliest " + unavail.earliest_frame.string() + ")")
      | let err: String =>
        _ReplayOps.fail(ctx, "input / " + err)
      end
    | _Oversized =>
      _ReplayOps.fail(ctx, "input / frame exceeds limit")
    | _InvalidHeader =>
      _ReplayOps.fail(ctx, "input / invalid header")
    | None =>
      if not ctx.frames_empty() then
        if not ctx.arm_deadline() then
          _ReplayOps.fail(ctx, "input / timer failed")
          return
        end
      else
        ctx.cancel_deadline()
      end
      if not reading then ctx.unmute() end
    end

  fun _dispatch(ctx: _ReplayContext, action: _ReplayAction) =>
    match \exhaustive\ action
    | let _: _Batch => _Unreachable()
    | _ReplayWaitRecord => ctx.set_phase(_ReplayWaitingSink)
    | let r: _WorkerRecord =>
      ctx.set_phase(_ReplayWaitingSink)
      ctx.write_record(r)
    | let output: Array[ByteSeq] val =>
      ctx.set_phase(_ReplayWaitingSink)
      ctx.write_sink(output)
    | let reason: String =>
      _ReplayOps.fail(ctx, reason)
    | None =>
      if ctx.should_checkpoint() then
        _ReplayOps.start_checkpoint(ctx, false)
      else
        ctx.schedule_resume()
      end
    end

primitive _ReplayWaitingSink is _ReplayPhase
  fun on_started(ctx: _ReplayContext) => None
  fun on_start_failure(ctx: _ReplayContext) => None

  fun on_received(ctx: _ReplayContext, data: Array[U8] iso) =>
    ctx.receive_bytes(consume data)

  fun on_send_accepted(ctx: _ReplayContext, id: USize) => None
  fun on_sent(ctx: _ReplayContext, id: USize) => None
  fun on_unthrottled(ctx: _ReplayContext) => None
  fun on_timer(ctx: _ReplayContext, id: USize) => None
  fun on_timer_failure(ctx: _ReplayContext) => None

  fun on_closed(ctx: _ReplayContext) =>
    _ReplayOps.fail(ctx, "input / source closed before end")

  fun start_reading(ctx: _ReplayContext) => None
  fun resume(ctx: _ReplayContext) => None

  fun written(ctx: _ReplayContext) =>
    if ctx.driver_written() then credited(ctx) end

  fun credited(ctx: _ReplayContext) =>
    if ctx.should_checkpoint() then
      _ReplayOps.start_checkpoint(ctx, false)
    else
      ctx.set_phase(_ReplayReading)
      _ReplayReading.advance(ctx, false)
    end

  fun step_checkpoint(ctx: _ReplayContext) => None
  fun downstream_prepared(ctx: _ReplayContext, cp: U64, d: _Bytes) => None
  fun downstream_committed(ctx: _ReplayContext, cp_id: U64) => None
  fun release_store(ctx: _ReplayContext) => None
  fun dispose(ctx: _ReplayContext) => _ReplayOps.dispose(ctx)

class val _ReplayCheckpointing is _ReplayPhase
  let ending: Bool
  let _acknowledge: Bool

  new val create(ending': Bool, acknowledge: Bool = true) =>
    ending = ending'
    _acknowledge = acknowledge

  fun on_started(ctx: _ReplayContext) => None
  fun on_start_failure(ctx: _ReplayContext) => None

  fun on_received(ctx: _ReplayContext, data: Array[U8] iso) =>
    _ReplayOps.checkpoint_received(ctx, ending, consume data)

  fun on_send_accepted(ctx: _ReplayContext, id: USize) => None
  fun on_sent(ctx: _ReplayContext, id: USize) => None
  fun on_unthrottled(ctx: _ReplayContext) => None
  fun on_timer(ctx: _ReplayContext, id: USize) => None
  fun on_timer_failure(ctx: _ReplayContext) => None

  fun on_closed(ctx: _ReplayContext) =>
    _ReplayOps.checkpoint_closed(ctx, ending)

  fun start_reading(ctx: _ReplayContext) => None
  fun resume(ctx: _ReplayContext) => None
  fun written(ctx: _ReplayContext) => None

  fun step_checkpoint(ctx: _ReplayContext) =>
    match \exhaustive\ ctx.step_checkpoint()
    | _StepProgress =>
      ctx.schedule_checkpoint_step()
    | let pos: U64 =>
      if _acknowledge then _ReplayOps.send_ack(ctx, pos, ending)
      else _ReplayOps.enter_ended(ctx)
      end
    | _ReplayWaitDownstream =>
      ctx.set_phase(_ReplayCommittingDownstream(ending))
    | let err: String =>
      _ReplayOps.fail(ctx, err)
    end

  fun downstream_prepared(ctx: _ReplayContext, cp: U64, d: _Bytes) => None

  fun downstream_committed(ctx: _ReplayContext, cp_id: U64) => None
  fun release_store(ctx: _ReplayContext) => None
  fun dispose(ctx: _ReplayContext) => _ReplayOps.dispose(ctx)

class val _ReplayPreparingDownstream is _ReplayPhase
  let ending: Bool

  new val create(ending': Bool) => ending = ending'

  fun on_started(ctx: _ReplayContext) => None
  fun on_start_failure(ctx: _ReplayContext) => None

  fun on_received(ctx: _ReplayContext, data: Array[U8] iso) =>
    _ReplayOps.checkpoint_received(ctx, ending, consume data)

  fun on_send_accepted(ctx: _ReplayContext, id: USize) => None
  fun on_sent(ctx: _ReplayContext, id: USize) => None
  fun on_unthrottled(ctx: _ReplayContext) => None
  fun on_timer(ctx: _ReplayContext, id: USize) => None
  fun on_timer_failure(ctx: _ReplayContext) => None

  fun on_closed(ctx: _ReplayContext) =>
    _ReplayOps.checkpoint_closed(ctx, ending)

  fun start_reading(ctx: _ReplayContext) => None
  fun resume(ctx: _ReplayContext) => None
  fun written(ctx: _ReplayContext) => None
  fun step_checkpoint(ctx: _ReplayContext) => None

  fun prepared(ctx: _ReplayContext) =>
    ctx.set_phase(_ReplayCheckpointing(ending))
    ctx.schedule_checkpoint_step()

  fun downstream_prepared(ctx: _ReplayContext, cp_id: U64, digest: _Bytes) =>
    match \exhaustive\ ctx.start_local_commit(cp_id, digest)
    | None => prepared(ctx)
    | let err: String =>
      _ReplayOps.fail(ctx, err)
    end

  fun downstream_committed(ctx: _ReplayContext, cp_id: U64) => None
  fun release_store(ctx: _ReplayContext) => None
  fun dispose(ctx: _ReplayContext) => _ReplayOps.dispose(ctx)

class val _ReplayCommittingDownstream is _ReplayPhase
  let ending: Bool

  new val create(ending': Bool) => ending = ending'

  fun on_started(ctx: _ReplayContext) => None
  fun on_start_failure(ctx: _ReplayContext) => None

  fun on_received(ctx: _ReplayContext, data: Array[U8] iso) =>
    _ReplayOps.checkpoint_received(ctx, ending, consume data)

  fun on_send_accepted(ctx: _ReplayContext, id: USize) => None
  fun on_sent(ctx: _ReplayContext, id: USize) => None
  fun on_unthrottled(ctx: _ReplayContext) => None
  fun on_timer(ctx: _ReplayContext, id: USize) => None
  fun on_timer_failure(ctx: _ReplayContext) => None

  fun on_closed(ctx: _ReplayContext) =>
    _ReplayOps.checkpoint_closed(ctx, ending)

  fun start_reading(ctx: _ReplayContext) => None
  fun resume(ctx: _ReplayContext) => None
  fun written(ctx: _ReplayContext) => None
  fun step_checkpoint(ctx: _ReplayContext) => None

  fun downstream_prepared(ctx: _ReplayContext, cp: U64, d: _Bytes) => None

  fun downstream_committed(ctx: _ReplayContext, cp_id: U64) =>
    match \exhaustive\ ctx.finish_downstream_commit(cp_id)
    | let pos: U64 =>
      _ReplayOps.send_ack(ctx, pos, ending)
    | let err: String =>
      _ReplayOps.fail(ctx, err)
    end

  fun release_store(ctx: _ReplayContext) => None
  fun dispose(ctx: _ReplayContext) => _ReplayOps.dispose(ctx)

class val _ReplaySendingAck is _ReplayPhase
  let ending: Bool

  new val create(ending': Bool) => ending = ending'

  fun on_started(ctx: _ReplayContext) => None
  fun on_start_failure(ctx: _ReplayContext) => None

  fun on_received(ctx: _ReplayContext, data: Array[U8] iso) =>
    _ReplayOps.checkpoint_received(ctx, ending, consume data)

  fun on_send_accepted(ctx: _ReplayContext, id: USize) =>
    ctx.send_accepted(id)

  fun on_sent(ctx: _ReplayContext, id: USize) =>
    if not ctx.send_sent(id) then return end
    if ending then
      if not ctx.frames_empty() then
        _ReplayOps.fail(ctx, "input / unexpected data after end")
      else
        _ReplayOps.end_input(ctx)
      end
    else
      ctx.set_phase(_ReplayReading)
      _ReplayReading.advance(ctx, false)
    end

  fun on_unthrottled(ctx: _ReplayContext) =>
    if not ctx.send_flush() then
      _ReplayOps.fail(ctx, "checkpoint / ack failed")
    end

  fun on_timer(ctx: _ReplayContext, id: USize) =>
    if ctx.deadline_fired(id) and ctx.send_expired() then
      _ReplayOps.fail(ctx, "checkpoint / ack deadline exceeded")
    end

  fun on_timer_failure(ctx: _ReplayContext) =>
    _ReplayOps.fail(ctx, "checkpoint / ack timer failed")

  fun on_closed(ctx: _ReplayContext) =>
    if ending then
      _ReplayOps.fail(ctx, "checkpoint / ack failed")
    else
      _ReplayOps.fail(ctx, "input / source closed before end")
    end

  fun start_reading(ctx: _ReplayContext) => None
  fun resume(ctx: _ReplayContext) => None
  fun written(ctx: _ReplayContext) => None
  fun step_checkpoint(ctx: _ReplayContext) => None
  fun downstream_prepared(ctx: _ReplayContext, cp: U64, d: _Bytes) => None
  fun downstream_committed(ctx: _ReplayContext, cp_id: U64) => None
  fun release_store(ctx: _ReplayContext) => None
  fun dispose(ctx: _ReplayContext) => _ReplayOps.dispose(ctx)

primitive _ReplayEnded is _ReplayPhase
  fun on_started(ctx: _ReplayContext) => None
  fun on_start_failure(ctx: _ReplayContext) => None

  fun on_received(ctx: _ReplayContext, data: Array[U8] iso) =>
    if data.size() > 0 then
      _ReplayOps.fail(ctx, "input / unexpected data after end")
    end

  fun on_send_accepted(ctx: _ReplayContext, id: USize) => None
  fun on_sent(ctx: _ReplayContext, id: USize) => None
  fun on_unthrottled(ctx: _ReplayContext) => None

  fun on_timer(ctx: _ReplayContext, id: USize) =>
    if ctx.deadline_fired(id) then
      _ReplayOps.fail(ctx, "input / close deadline exceeded")
    end

  fun on_timer_failure(ctx: _ReplayContext) =>
    _ReplayOps.fail(ctx, "input / timer failed")

  fun on_closed(ctx: _ReplayContext) =>
    ctx.cancel_deadline()
    match ctx.driver_close()
    | let reason: String =>
      _ReplayOps.fail(ctx, reason)
      return
    end
    let done = ctx.completed()
    ctx.set_phase(_ReplayDraining)
    ctx.notify_end_input(done)

  fun start_reading(ctx: _ReplayContext) => None
  fun resume(ctx: _ReplayContext) => None
  fun written(ctx: _ReplayContext) => None
  fun step_checkpoint(ctx: _ReplayContext) => None
  fun downstream_prepared(ctx: _ReplayContext, cp: U64, d: _Bytes) => None
  fun downstream_committed(ctx: _ReplayContext, cp_id: U64) => None
  fun release_store(ctx: _ReplayContext) => None
  fun dispose(ctx: _ReplayContext) => _ReplayOps.dispose(ctx)

primitive _ReplayDraining is _ReplayPhase
  fun on_started(ctx: _ReplayContext) => None
  fun on_start_failure(ctx: _ReplayContext) => None
  fun on_received(ctx: _ReplayContext, data: Array[U8] iso) => None
  fun on_send_accepted(ctx: _ReplayContext, id: USize) => None
  fun on_sent(ctx: _ReplayContext, id: USize) => None
  fun on_unthrottled(ctx: _ReplayContext) => None
  fun on_timer(ctx: _ReplayContext, id: USize) => None
  fun on_timer_failure(ctx: _ReplayContext) => None
  fun on_closed(ctx: _ReplayContext) => None
  fun start_reading(ctx: _ReplayContext) => None
  fun resume(ctx: _ReplayContext) => None
  fun written(ctx: _ReplayContext) => None
  fun step_checkpoint(ctx: _ReplayContext) => None
  fun downstream_prepared(ctx: _ReplayContext, cp: U64, d: _Bytes) => None
  fun downstream_committed(ctx: _ReplayContext, cp_id: U64) => None

  fun release_store(ctx: _ReplayContext) =>
    ctx.dispose_session()
    ctx.set_phase(_ReplayClosed)
    ctx.notify_store_released()

  fun dispose(ctx: _ReplayContext) =>
    ctx.dispose_session()
    ctx.set_phase(_ReplayClosed)

primitive _ReplayClosed is _ReplayPhase
  fun on_started(ctx: _ReplayContext) => None
  fun on_start_failure(ctx: _ReplayContext) => None
  fun on_received(ctx: _ReplayContext, data: Array[U8] iso) => None
  fun on_send_accepted(ctx: _ReplayContext, id: USize) => None
  fun on_sent(ctx: _ReplayContext, id: USize) => None
  fun on_unthrottled(ctx: _ReplayContext) => None
  fun on_timer(ctx: _ReplayContext, id: USize) => None
  fun on_timer_failure(ctx: _ReplayContext) => None
  fun on_closed(ctx: _ReplayContext) => None
  fun start_reading(ctx: _ReplayContext) => None
  fun resume(ctx: _ReplayContext) => None
  fun written(ctx: _ReplayContext) => None
  fun step_checkpoint(ctx: _ReplayContext) => None
  fun downstream_prepared(ctx: _ReplayContext, cp: U64, d: _Bytes) => None
  fun downstream_committed(ctx: _ReplayContext, cp_id: U64) => None
  fun release_store(ctx: _ReplayContext) => None
  fun dispose(ctx: _ReplayContext) => None
