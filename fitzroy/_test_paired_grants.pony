use pt = "pony_test"
use time = "time"

class \nodoc\ iso _TestPairedGrants is pt.UnitTest
  fun name(): String => "replay/paired/grants"

  fun apply(h: pt.TestHelper) ? =>
    for n in [as U64: 1; 2; 3; 5].values() do
      for pos in [as U64: 0; 7].values() do
        for count in [as U64: 0; 1; n - 1; n; n + 1; 2 * n].values() do
          _interval(h, pos, n, count)?
        end
      end
    end
    _late(h)?
    _pending_resume(h)?
    for mode in
      ["kind"; "position"; "phase"; "repeat"; "commit"; "stop"].values()
    do
      _invalid(h, mode)?
    end

  fun _interval(h: pt.TestHelper, pos: U64, every: U64, count: U64) ? =>
    var turn = _InputTurn(pos)
    let r = _TestPairInput(h, turn, every)
    let ctx = r.ctx
    r.start([])?
    ctx.inline_sent = true
    var i: U64 = 0
    while i < count do
      i = i + 1
      ctx.feed(_ReplayTestMsg.framed_data(pos + i, "/x".array())?)
      let prior = r.port.records.shift()?._1
      h.assert_true(turn is prior)
      turn = _InputTurn(pos + i)
      r.accept(prior, turn, _ReplayWaitRecord)
      r.accept(prior, turn, _ReplayWaitRecord)
      if (i % every) == 0 then
        turn = _commit(r, turn, (i / every).usize())?
      end
      h.assert_eq[USize](0, r.port.checkpoints.size())
      h.assert_eq[USize]((i / every).usize() + 1, ctx.sent_frames.size())
    end
    ctx.feed(_ReplayTestMsg.framed_end(pos + count))
    var acks = (count / every).usize()
    if (count % every) != 0 then
      acks = acks + 1
      turn = _commit(r, turn, acks)?
    end
    h.assert_eq[USize](acks + 1, ctx.sent_frames.size())
    h.assert_true(ctx.phase is _ReplayEnded)
    h.assert_eq[USize](0, r.port.results.size())
    ctx.phase.on_closed(ctx)
    h.assert_true(turn is r.port.results(0)?)

  fun _commit(r: _TestPairInput, old: _InputTurn, i: USize): _InputTurn ? =>
    r.h.assert_true(old is r.port.checkpoints.shift()?)
    let next = _InputTurn(old.position)
    r.accept(old, next, _ReplayWaitCommit)
    r.accept(old, next, _ReplayWaitCommit)
    r.ack(i, old.position)?
    next

  fun _pending_resume(h: pt.TestHelper) ? =>
    let r = _TestPairInput(h, _InputTurn(0), 1)
    let ctx = r.ctx
    ctx.phase.on_started(ctx)
    let id = ctx.last_send_id
    ctx.feed(_ReplayTestMsg.framed_data(1, "/x".array())?)
    h.assert_true(ctx.active_timer isnt None)
    ctx.phase.dispose(ctx)
    ctx.phase.on_sent(ctx, id)
    ctx.phase.start_reading(ctx)
    ctx.phase.on_closed(ctx)
    h.assert_eq[USize](0, r.port.ready_count)
    h.assert_eq[USize](0, r.port.submitted)
    h.assert_eq[USize](1, ctx.hard_close_calls)
    h.assert_true(ctx.active_timer is None)
    h.assert_eq[USize](1, r.port.results.size())
    h.assert_eq[String]("input / cancelled", r.port.results(0)? as String)

  fun _late(h: pt.TestHelper) ? =>
    let r = _TestPairInput(h, _InputTurn(0), 1)
    let ctx = r.ctx
    r.session.stop(ctx, ctx.phase, false, None)
    r.session.stop(ctx, ctx.phase, false, "late")
    h.assert_true(ctx.phase is _ReplayClosed)
    h.assert_eq[USize](0, ctx.hard_close_calls)
    _ReplayOps.attached(ctx, ctx.phase)
    ctx.phase.on_closed(ctx)
    h.assert_eq[USize](1, ctx.hard_close_calls)
    h.assert_eq[USize](1, r.port.results.size())
    h.assert_eq[String]("input / cancelled", r.port.results(0)? as String)

  fun _invalid(h: pt.TestHelper, mode: String) ? =>
    let first = _InputTurn(0)
    let r = _TestPairInput(h, first, 1)
    let ctx = r.ctx
    r.start(_ReplayTestMsg.framed_data(1, "/x".array())?)?
    let next = _InputTurn(1)
    match mode
    | "kind" => r.accept(first, next, _ReplayWaitCommit)
    | "position" => r.accept(first, _InputTurn(2), _ReplayWaitRecord)
    | "phase" =>
      ctx.phase = _ReplayReading
      r.accept(first, next, _ReplayWaitRecord)
    | "repeat" =>
      r.accept(first, next, _ReplayWaitRecord)
      r.accept(next, next, _ReplayWaitCommit)
    | "commit" =>
      r.accept(first, next, _ReplayWaitRecord)
      r.accept(next, _InputTurn(2), _ReplayWaitCommit)
      h.assert_eq[USize](1, ctx.sent_frames.size())
    | "stop" =>
      r.accept(first, next, _ReplayWaitRecord)
      r.accept(next, _InputTurn(1), _ReplayWaitCommit)
      h.assert_true(ctx.active_timer isnt None)
      ctx.phase.dispose(ctx)
      ctx.phase.on_sent(ctx, ctx.last_send_id)
    end
    ctx.phase.on_closed(ctx)
    h.assert_eq[USize](1, r.port.results.size())
    if mode == "stop" then
      h.assert_true(ctx.active_timer is None)
      h.assert_eq[USize](1, ctx.hard_close_calls)
    end
    let reason =
      if mode == "stop" then "input / cancelled"
      else "input / unexpected connector reply"
      end
    h.assert_eq[String](reason, r.port.results(0)? as String)
    h.assert_eq[USize](1, r.port.submitted)
    h.assert_true(ctx.phase is _ReplayClosed)

class \nodoc\ iso _TestPairedCancel is pt.UnitTest
  let _mode: String

  new iso create(mode: String) => _mode = mode

  fun name(): String => "replay/paired/" + _mode

  fun apply(h: pt.TestHelper) =>
    h.long_test(time.Nanos.from_seconds(5))
    _TestInputCancel(h, _mode)

actor \nodoc\ _TestInputCancel is _InputObserver
  let _h: pt.TestHelper
  let _source: _ReplaySource
  let _expected: String

  new create(h: pt.TestHelper, mode: String) =>
    _expected =
      if mode == "cancel" then "input / cancelled"
      else "input / unexpected connector reply"
      end
    _h = h
    let grant = _InputTurn(0)
    _source = _ReplaySource.paired(this, "s", 1, grant)
    let target = _SourceTarget(_source, grant)
    h.assert_true(target.identity() is _source)
    match mode
    | "early-completed" => target.completed(_InputTurn(1))
    | "early-committed" => target.committed(_InputTurn(0))
    end
    target.cancel()
    target.completed(_InputTurn(1))
    target.committed(_InputTurn(1))
    target.cancel()

  be input_ready(source: _ReplaySource) => _h.complete(false)

  be input_record(source: _ReplaySource, turn: _InputTurn, body: _Bytes) =>
    _h.complete(false)

  be input_checkpoint(source: _ReplaySource, turn: _InputTurn) =>
    _h.complete(false)

  be input_settled(source: _ReplaySource, result: (_InputTurn | String)) =>
    _h.assert_true(source is _source)
    match result
    | let reason: String => _h.assert_eq[String](_expected, reason)
    else _h.fail("input reported success after cancellation")
    end
    _h.complete(true)
