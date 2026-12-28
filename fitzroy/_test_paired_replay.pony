use pt = "pony_test"

class \nodoc\ iso _TestPairedReplay is pt.UnitTest
  fun name(): String => "replay/paired/ack"

  fun apply(h: pt.TestHelper) ? =>
    for mode in ["inline"; "delay"; "cancel"; "lost"].values() do
      let f = _TestOrigin(h)?
      try _run(f, mode)?
      else error
      then f.dispose()
      end
      if mode == "lost" then
        let next = _TestOrigin(h where prior = f.roots)?
        try
          next.connect(1)?
          let r = _TestPairInput(h, next.s.current()?, 1)
          r.start(_ReplayTestMsg.framed_end(1))?
          h.assert_true(r.ctx.phase is _ReplayEnded)
          h.assert_eq[USize](1, r.ctx.sent_frames.size())
          r.finish(next)?
        else error
        then next.dispose()
        end
      end
    end

  fun _run(f: _TestOrigin, mode: String) ? =>
    let h = f.h
    f.connect()?
    let r = _TestPairInput(h, f.s.current()?, 1)
    let ctx = r.ctx
    let one = _ReplayTestMsg.framed_data(1, "/x".array())?
    let two = _ReplayTestMsg.framed_data(2, "/z".array())?
    let last = _ReplayTestMsg.framed_end(2)
    r.start(_Join([one; two; last]))?
    for i in [as USize: 1; 2].values() do
      r.blocked(i, i)
      (let turn, let body) = r.port.records.shift()?
      h.assert_true(turn is f.s.turn)
      let expected = if i == 1 then "/x" else "/z" end
      h.assert_array_eq[U8](expected.array(), body)
      let count = f.s.completions
      f.owner.record(h, turn, body)
      f.transfer(turn, count, false)?
      h.assert_eq[USize](0, r.port.checkpoints.size())
      r.blocked(i, i)
      let done = f.s.current()?
      r.accept(turn, done, _ReplayWaitRecord)
      h.assert_eq[USize](1, r.port.checkpoints.size())
      let cp = r.port.checkpoints.shift()?
      h.assert_true(cp is done)
      f.owner.checkpoint(h, cp)
      f.vote(cp)?
      f.publish()?
      r.blocked(i, i)
      f.receive()?
      let committed = f.s.current()?
      h.assert_true(committed isnt cp)
      r.blocked(i, i)
      if mode == "cancel" then
        ctx.phase.dispose(ctx)
        r.accept(cp, committed, _ReplayWaitCommit)
        r.failed(f)?
        h.assert_eq[USize](1, ctx.sent_frames.size())
        return
      end
      ctx.inline_sent = mode == "inline"
      r.accept(cp, committed, _ReplayWaitCommit)
      r.ack(i, i.u64())?
      if mode != "inline" then
        let id = ctx.last_send_id
        ctx.phase.on_sent(ctx, id - 1)
        r.blocked(i, i + 1)
        if mode == "lost" then
          ctx.phase.on_closed(ctx)
          ctx.phase.on_sent(ctx, id)
          r.failed(f)?
          return
        end
        ctx.phase.on_sent(ctx, id)
      end
      if i == 1 then
        h.assert_true(r.port.records(0)?._1 is committed)
      end
    end
    h.assert_eq[USize](3, ctx.sent_frames.size())
    h.assert_true(ctx.phase is _ReplayEnded)
    r.finish(f)?

class \nodoc\ _TestPairInput
  let h: pt.TestHelper
  let session: _PairedReplay
  let ctx: _FakeReplayContext
  embed port: _TestInputPort = _TestInputPort

  new create(h': pt.TestHelper, turn: _InputTurn, every: U64) =>
    h = h'
    session = _PairedReplay(port, "s", every, turn)
    ctx = _FakeReplayContext.committed(session)

  fun ref start(data: _Bytes) ? =>
    ctx.phase.on_started(ctx)
    let id = ctx.last_send_id
    (let pos, let stream) =
      _ReplayTestMsg.decode_resume(
        _ReplayTestMsg.check_len(h, ctx.sent_frames(0)?)?)?
    h.assert_eq[U64](session.completed(), pos)
    h.assert_eq[String]("s", stream)
    ctx.feed(data)
    ctx.phase.on_sent(ctx, id + 1)
    h.assert_eq[USize](0, port.ready_count)
    ctx.phase.on_sent(ctx, id)
    h.assert_eq[USize](1, port.ready_count)
    blocked(0, 1)
    ctx.phase.start_reading(ctx)

  fun ref blocked(count: USize, writes: USize) =>
    h.assert_true(ctx.muted)
    h.assert_eq[USize](count, port.submitted)
    h.assert_eq[USize](writes, ctx.sent_frames.size())
    h.assert_eq[USize](0, port.results.size())

  fun ref accept(
    old: _InputTurn,
    next: _InputTurn,
    action: (_ReplayWaitRecord | _ReplayWaitCommit))
  =>
    session.accept(ctx, ctx.phase, old, next, action)

  fun ref ack(i: USize, pos: U64) ? =>
    let bytes = ctx.sent_frames(i)?
    let body = _ReplayTestMsg.check_len(h, bytes)?
    h.assert_eq[U64](pos, _ReplayTestMsg.decode_checkpointed(body)?)
    if pos < 128 then
      h.assert_array_eq[U8]([0; 0; 0; 4; 0x93; 1; 5; pos.u8()], bytes)
    end

  fun ref failed(f: _TestOrigin) ? =>
    ctx.phase.on_closed(ctx)
    h.assert_eq[USize](1, port.submitted)
    h.assert_eq[USize](1, port.results.size())
    let err = port.results(0)? as String
    f.owner.settled(h, err)
    h.assert_eq[String](err, f.result()?.failure as String)

  fun ref finish(f: _TestOrigin) ? =>
    h.assert_eq[USize](0, port.results.size())
    ctx.phase.on_closed(ctx)
    ctx.phase.on_closed(ctx)
    ctx.phase.dispose(ctx)
    h.assert_eq[USize](1, port.results.size())
    let turn = port.results(0)? as _InputTurn
    h.assert_true(turn is f.s.turn)
    f.owner.settled(h, turn)
    f.end_input()?
    f.confirm()?

class \nodoc\ _TestInputPort is _InputPort
  var ready_count: USize = 0
  var submitted: USize = 0
  embed records: Array[(_InputTurn, _Bytes)] = Array[(_InputTurn, _Bytes)]
  embed checkpoints: Array[_InputTurn] = Array[_InputTurn]
  embed results: Array[(_InputTurn | String)] = Array[(_InputTurn | String)]

  fun ref ready() => ready_count = ready_count + 1

  fun ref record(turn: _InputTurn, body: _Bytes) =>
    submitted = submitted + 1
    records.push((turn, body))

  fun ref checkpoint(turn: _InputTurn) => checkpoints.push(turn)

  fun ref settled(result: (_InputTurn | String)) => results.push(result)
