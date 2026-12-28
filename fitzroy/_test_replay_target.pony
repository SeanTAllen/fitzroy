use files = "files"
use pt = "pony_test"

class \nodoc\ _TestReplayTarget is _OutputTarget
  embed commands: Array[_WorkerAction] = Array[_WorkerAction]
  var cancelled: USize = 0
  let _id: Any tag

  new create() => _id = this
  new keyed(id: Any tag) => _id = id

  fun identity(): Any tag => _id
  fun ref record(r: _WorkerRecord) => commands.push(r)
  fun ref prepare(p: _WorkerPrepare) => commands.push(p)
  fun ref commit(c: _WorkerCommit) => commands.push(c)
  fun ref finish(f: _WorkerFinish) => commands.push(f)
  fun ref cancel() => cancelled = cancelled + 1

class \nodoc\ _TestReplayRun
  let _h: pt.TestHelper
  let dir: files.FilePath
  let job: _CommittedSpec
  let owner: _CommittedReplay
  let decision: _WorkerDecision
  let target: _TestReplayTarget = _TestReplayTarget
  let ctx: _FakeReplayContext
  let ready: _OutputReady
  let vote: _LedgerReceipt
  let ending: Bool
  let split: Bool
  var turn: _OutputTurn

  new create(
    h: pt.TestHelper,
    path: files.FilePath,
    ending': Bool = false,
    split': Bool = false,
    ops: (_LedgerOps | None) = None)
    ?
  =>
    _h = h
    dir = path
    ending = ending'
    split = split'
    job =
      if split then _WorkerFrames.job()?
      else _TestCommittedFixture.plain()?
      end
    let f = _TestWorkerFixture
    _CommittedStorage.init(dir, job, f.gen()) as _Bytes
    let opening = _CommittedStorage.open(dir, job, f.id(), ops)
    owner = _CommittedReplay(if ending then 2 else 1 end, opening)
    decision = owner.step_open() as _WorkerDecision
    owner.connected(target)
    ctx = _FakeReplayContext.committed(owner)
    let b = decision.binding
    let state = _RestoreLedger(b, 1, None, None) as _LedgerState
    ready = _OutputReady(state, 4096)
    turn = _OutputTurn(ready)
    vote =
      _LedgerReceipt(
        b, 1, 1, 0, _LedgerFixture.bytes(0), 1, 1, _LedgerFixture.bytes(3))

  fun ref reply(event: _OutputProgress) ? =>
    turn = _OutputTurn(event)
    let action = owner.output(target, turn) as _WorkerReply
    _ReplayOps.progress(ctx, ctx.phase, action)

  fun ref start() ? =>
    _h.assert_true(owner.output(_TestReplayTarget, turn) is None)
    _h.assert_true(owner.output(target, turn) is _ReplayListen)
    ctx.phase.on_started(ctx)
    let frame = _ReplayTestMsg.check_len(_h, ctx.sent_frames(0)?)?
    (let pos, let stream) = _ReplayTestMsg.decode_resume(frame)?
    _h.assert_eq[U64](0, pos)
    _h.assert_eq[String]("s1", stream)
    ctx.phase.on_sent(ctx, ctx.last_send_id)
    ctx.phase.start_reading(ctx)
    _h.assert_true(ctx.phase is _ReplayReading)

  fun ref supply() ? =>
    ctx.feed(_ReplayTestMsg.framed_data(1, "a".array())?)
    if split then
      _h.assert_true(owner.driver_pending())
      _h.assert_eq[USize](0, target.commands.size())
      _h.assert_eq[USize](1, ctx.scheduled_resumes)
      ctx.phase.resume(ctx)
    end
    _h.assert_true(ctx.phase is _ReplayWaitingSink)
    _h.assert_true(ctx.muted)
    _h.assert_eq[U64](0, owner.completed())
    _h.assert_eq[USize](1, target.commands.size())
    let record = target.commands(0)? as _WorkerRecord
    _h.assert_true(record.turn is turn)
    _h.assert_eq[U64](1, record.frame)
    _h.assert_array_eq[U8]("a".array(), _Join(record.chunks))
    if ending then ctx.feed(_ReplayTestMsg.framed_end(1)) end

  fun ref credit() ? =>
    reply(_OutputCredited)?
    if split and ending then
      _h.assert_eq[USize](1, target.commands.size())
      _h.assert_eq[U64](1, owner.completed())
      _h.assert_eq[USize](2, ctx.scheduled_resumes)
      ctx.phase.resume(ctx)
    elseif split then
      _h.assert_eq[USize](1, ctx.scheduled_resumes)
    end
    let p = target.commands(1)? as _WorkerPrepare
    _h.assert_true(p.turn is turn)
    _h.assert_eq[U64](1, p.position)
    _h.assert_eq[U64](1, p.cp)
    _h.assert_eq[USize](1, ctx.sent_frames.size())

  fun ref prepare() ? =>
    reply(_OutputPrepared(ready, vote))?
    _h.assert_true(_PhaseCheck.checkpointing(ctx.phase, ending))
    _h.assert_eq[USize](1, ctx.scheduled_steps)
    _h.assert_eq[USize](1, ctx.sent_frames.size())

  fun ref publish() ? =>
    var steps: USize = 0
    while steps < 16 do
      steps = steps + 1
      ctx.phase.step_checkpoint(ctx)
      _h.assert_eq[USize](1, ctx.sent_frames.size())
      if target.commands.size() == 3 then break end
      _h.assert_eq[USize](steps + 1, ctx.scheduled_steps)
    end
    let c = target.commands(2)? as _WorkerCommit
    _h.assert_true(c.turn is turn)
    _h.assert_true(c.decision.receipt.matches(vote))
    _h.assert_true(ctx.muted)

  fun ref confirm() ? =>
    let after = _RestoreLedger(decision.binding, 1, vote, None) as _LedgerState
    let next = _OutputReady(after, ready.quota)
    reply(_OutputCommitted(next, vote))?
    _h.assert_true(_PhaseCheck.sending_ack(ctx.phase, ending))
    _h.assert_eq[USize](2, ctx.sent_frames.size())
    let frame = _ReplayTestMsg.check_len(_h, ctx.sent_frames(1)?)?
    _h.assert_eq[U64](1, _ReplayTestMsg.decode_checkpointed(frame)?)
    _h.assert_true(ctx.muted)
    _h.assert_eq[USize](3, target.commands.size())

  fun ref drain() ? =>
    ctx.phase.on_sent(ctx, ctx.last_send_id)
    if not ending then
      _h.assert_true(ctx.phase is _ReplayReading)
      _h.assert_false(ctx.muted)
      ctx.feed(_ReplayTestMsg.framed_end(1))
    end
    _h.assert_true(ctx.phase is _ReplayEnded)
    _h.assert_true(ctx.unmuted_before_close)
    _h.assert_eq[USize](3, target.commands.size())
    ctx.phase.on_closed(ctx)
    _h.assert_true(ctx.phase is _ReplayDraining)
    _h.assert_eq[U64](1, ctx.ended_count as U64)
    let f = target.commands(3)? as _WorkerFinish
    _h.assert_true(f.turn is turn)
    _h.assert_eq[U64](1, f.position)

  fun ref until_stage(stage: String) ? =>
    if stage == "connecting" then return end
    start()?
    if stage == "started" then return end
    supply()?
    if stage == "credit" then return end
    credit()?
    if stage == "vote" then return end
    prepare()?
    if stage == "publication" then return end
    publish()?
    if stage == "confirmation" then return end
    confirm()?
    if stage == "ack" then return end
    drain()?
    if stage != "drain" then error end
