// END has no frame number of its own. A final sweep can change state
// even when the sender already has the last DATA acknowledgement.
primitive _ReplayFlushing is _ReplayPhase
  fun on_started(ctx: _ReplayContext) => None
  fun on_start_failure(ctx: _ReplayContext) => None

  fun on_received(ctx: _ReplayContext, data: Array[U8] iso) =>
    _ReplayOps.checkpoint_received(ctx, true, consume data)

  fun on_send_accepted(ctx: _ReplayContext, id: USize) => None
  fun on_sent(ctx: _ReplayContext, id: USize) => None
  fun on_unthrottled(ctx: _ReplayContext) => None
  fun on_timer(ctx: _ReplayContext, id: USize) => None
  fun on_timer_failure(ctx: _ReplayContext) => None
  fun on_closed(ctx: _ReplayContext) => _ReplayOps.checkpoint_closed(ctx, true)
  fun start_reading(ctx: _ReplayContext) => None

  fun resume(ctx: _ReplayContext) =>
    match \exhaustive\ ctx.driver_resume()
    | let output: _SinkBuffers => ctx.write_sink(output)
    | let reason: String => _ReplayOps.fail(ctx, reason)
    | None =>
      if ctx.driver_pending() then ctx.schedule_resume()
      else _ReplayOps.start_checkpoint(ctx, true, ctx.has_unsaved_work())
      end
    | let r: _WorkerRecord => ctx.write_record(r)
    | let _: _Batch | _ReplayWaitRecord => _Unreachable()
    end

  fun written(ctx: _ReplayContext) =>
    if ctx.driver_written() then ctx.schedule_resume() end

  fun step_checkpoint(ctx: _ReplayContext) => None
  fun downstream_prepared(ctx: _ReplayContext, cp: U64, d: _Bytes) => None
  fun downstream_committed(ctx: _ReplayContext, cp_id: U64) => None
  fun release_store(ctx: _ReplayContext) => None
  fun dispose(ctx: _ReplayContext) => _ReplayOps.dispose(ctx)
