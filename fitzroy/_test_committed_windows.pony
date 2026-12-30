use buffered = "buffered"
use files = "files"
use pt = "pony_test"

primitive \nodoc\ _FailWindowOutput is Codec[String]
  fun schema(): String => "fail-window"

  fun encode(value: String, writer: buffered.Writer): Array[ByteSeq] val ? =>
    // Count windows flush in reverse order. Only the second key fails.
    if value == "a/100/1" then error end
    [value]

  fun decode(data: _Bytes): String => String.from_array(data)

class \nodoc\ iso _TestCommittedWindows is pt.UnitTest
  fun name(): String => "ledger/worker/window-restart"

  fun apply(h: pt.TestHelper) ? =>
    let input = ReplaySourceConfig[String](_Stamp, "::1", 0, "clock")
    let src = Fitzroy.replay_source[String]("Input", input)
    let windows = Fitzroy.count_windows(3).over(_WindowCount)
    let valid = src.key_by(_SlideKey).to_window(windows, 2, _CounterCodec)
    // The codec produces a real record with no bytes for each result.
    let app =
      Fitzroy.to_committed_sink[String](
        valid, _Sample[String]("text", ""), _TestDeclaration.id())
    let job = app._spec("A", "1") as _CommittedSpec
    let failing =
      Fitzroy.to_committed_sink[String](
        valid, _FailWindowOutput, _TestDeclaration.id())
    let broken = failing._spec("A", "1") as _CommittedSpec
    let bad = _ReceiverFixture.root(h)?
    _CommittedStorage.init(bad, broken, _TestWorkerFixture.gen()) as _Bytes
    _WindowRun(h, bad, broken, 0)? .> tail()? .> fail_encoding()?
    _WindowRun(h, bad, broken, 2)? .> retry_encoding()?
    for cut in ["ack"; "record"; "vote"; "commit"; "confirmed"].values() do
      let dir = _ReceiverFixture.root(h)?
      _CommittedStorage.init(dir, job, _TestWorkerFixture.gen()) as _Bytes
      let first = _WindowRun(h, dir, job, 0)?
      first.tail()?
      if cut != "ack" then first.flush(cut)? end
      first.close()
      let next = _WindowRun(h, dir, job, 2)?
      next.repeat_end((cut == "commit") or (cut == "confirmed"))?
      next.close()
      _WindowRun(h, dir, job, 2)? .> repeat_end(true)? .> close()
    end
    let dir = _ReceiverFixture.root(h)?
    _CommittedStorage.init(dir, job, _TestWorkerFixture.gen()) as _Bytes
    let run = _WindowRun(h, dir, job, 0)?
    let path = _TestWorkerFixture.file(dir, "output.current")?
    run.tail()?
    let open = _ReadAllBytes(path)?
    run.flush("confirmed")?
    run.close()
    let closed = _ReadAllBytes(path)?
    _mismatch(h, job, open, closed)?
    _mismatch(h, job, closed, open)?
    _limits(h, job, open)?
    _WindowRun(h, dir, job, 2)? .> reject_data() .> close()

  fun _sections(job: _CommittedSpec): USize =>
    // Magic, description length and bytes, three counters, lineage, receipt.
    9 + job.description.size() + 40 + _ReceiptBytes.size()

  fun _limits(h: pt.TestHelper, job: _CommittedSpec, open: _Bytes) ? =>
    let f = _TestWorkerFixture
    let g = _LedgerFixture
    let b = job.binding(f.id())?
    let max = U64.max_value()
    let start = _sections(job)
    let sections = open.trim(start, open.size() - 32)
    let last = g.second(b, 5, max - 1, max - 2 where pos = max - 1, count = 0)
    let prior = g.second(b, 5, max - 2, max - 3 where pos = max - 2, count = 0)
    let early = _ReceiverFixture.root(h)?
    let data = _TestCommittedFixture.image(job, prior, sections)?
    f.seed(early, f.bytes(job, f.id(), 7)?, 26 where current = data)?
    let available = _WorkerFrames.open(early, job)?
    let drive = _TestWorkerDrive(available)?
    h.assert_eq[USize](0, drive.frame("1")?.size())
    h.assert_eq[U64](max - 1, available.completed())
    available.dispose()
    let full = g.second(b, 5, max, max - 1 where pos = max, count = 0)
    for cmd in ["full"; "start"; "finish"; "exhausted"; "end"].values() do
      let dir = _ReceiverFixture.root(h)?
      let saved: U64 = if cmd == "exhausted" then max - 1 else 7 end
      let r = if cmd == "full" then full else last end
      let image = _TestCommittedFixture.image(job, r, sections)?
      f.seed(dir, f.bytes(job, f.id(), saved)?, 26 where current = image)?
      if cmd == "full" then
        f.reject(_TestReserve(dir, job, f.id())?)?
        continue
      end
      let w = _WorkerFrames.open(dir, job)?
      let x = _TestWorkerDrive(w)?
      match cmd
      | "start" =>
        h.assert_eq[String](
          "output / worker exhausted", w.start("1".array()) as String)
      | "finish" =>
        h.assert_eq[String](
          "output / unexpected worker finish", w.finish() as String)
      | "exhausted" =>
        h.assert_eq[String](
          "output / worker exhausted", w.flush_windows() as String)
      else
        h.assert_true(w.flush_windows() as Bool)
        let seal = _Segment.sealer(b, 8, last, 4096) as _SegmentSealer
        var turns: USize = 0
        while w.pending() do
          turns = turns + 1
          if turns > 16 then error end
          match w.resume()
          | let record: _WorkerRecord =>
            seal.record(record.frame, record.chunks)._3 as None
            x.turn = _OutputTurn(_OutputCredited)
            w.output(x.turn) as _WorkerPending
          | _WorkerPending | let _: _WorkerIdle => None
          else error
          end
        end
        let vote = seal.finish(max - 1) as _LedgerReceipt
        h.assert_eq[U64](2, vote.count)
        x.begin(vote)?
        h.assert_eq[U64](max, x.publish()?.decision.request.cp_id)
        x.confirm(vote)?
        h.assert_eq[U64](max - 1, (w.finish() as _WorkerFinish).position)
      end
      w.dispose()
      if cmd == "end" then
        let restored = _WorkerFrames.open(dir, job)?
        let decision = restored.decision().receipt as _LedgerReceipt
        h.assert_true(decision.terminal())
        h.assert_eq[U64](max, decision.cp_id)
        h.assert_eq[U64](max - 1, restored.completed())
        restored.dispose()
      end
    end

  fun _mismatch(
    h: pt.TestHelper,
    job: _CommittedSpec,
    header: _Bytes,
    sections: _Bytes)
    ?
  =>
    // Both images cover the same two inputs. Swap their window state
    // and recompute the checksum so the reader reaches the marker check.
    let start = _sections(job)
    let body =
      _Join(
        [header.trim(0, start); sections.trim(start, sections.size() - 32)])
    let f = _TestCommittedFixture
    let data = f.checksum(body)?
    let load = _CommittedImage.restore(job, f.saved()?, _ReadImage(data, 7))
      as _CommittedRestore
    var steps: USize = 0
    while steps < 64 do
      steps = steps + 1
      match load.step()
      | _StepProgress => None
      | let reason: String =>
        h.assert_eq[String](
          "checkpoint / read / inconsistent final interval", reason)
        return
      else error
      end
    end
    error

class \nodoc\ _WindowRun
  let _h: pt.TestHelper
  let _owner: _CommittedReplay
  let _decision: _WorkerDecision
  let _target: _TestReplayTarget = _TestReplayTarget
  let _ctx: _FakeReplayContext
  var _ready: _OutputReady
  var _resumes: USize = 0
  var _steps: USize = 0

  new create(
    h: pt.TestHelper,
    dir: files.FilePath,
    job: _CommittedSpec,
    position: U64)
    ?
  =>
    _h = h
    let opening = _CommittedStorage.open(dir, job, _TestWorkerFixture.id())
    _owner = _CommittedReplay(3, opening)
    var action = _owner.step_open()
    var turns: USize = 0
    while action is _StepProgress do
      turns = turns + 1
      if turns > 64 then error end
      action = _owner.step_open()
    end
    _decision = action as _WorkerDecision
    _owner.connected(_target)
    _ctx = _FakeReplayContext.committed(_owner)
    let state = _RestoreLedger(
      _decision.binding, _decision.session, _decision.receipt, None)
      as _LedgerState
    _ready = _OutputReady(state, 4096)
    _owner.output(_target, _OutputTurn(_ready)) as _ReplayListen
    _ctx.phase.on_started(_ctx)
    let frame = _ReplayTestMsg.check_len(h, _ctx.sent_frames(0)?)?
    h.assert_eq[U64](position, _ReplayTestMsg.decode_resume(frame)?._1)
    _ctx.phase.on_sent(_ctx, _ctx.last_send_id)
    _ctx.phase.start_reading(_ctx)

  fun ref _pump() ? =>
    while _resumes < _ctx.scheduled_resumes do
      _resumes = _resumes + 1
      if _resumes > 64 then error end
      _ctx.phase.resume(_ctx)
    end

  fun ref _reply(event: _OutputProgress) ? =>
    let action = _owner.output(_target, _OutputTurn(event)) as _WorkerReply
    _ReplayOps.progress(_ctx, _ctx.phase, action)

  fun ref _seal(): _SegmentSealer ? =>
    _Segment.sealer(
      _decision.binding, _decision.session, _ready.state.head, _ready.quota)
      as _SegmentSealer

  fun _keys(n: USize) ? =>
    _h.assert_array_eq[USize]([n], _owner.key_counts() as Array[USize] val)

  fun ref tail() ? =>
    _keys(0)?
    for (i, key) in ["1"; "100"].pairs() do
      _ctx.feed(_ReplayTestMsg.framed_data(i.u64() + 1, key.array())?)
      _pump()?
      _keys(i + 1)?
      _h.assert_eq[USize](0, _target.commands.size())
    end
    _ctx.feed(_ReplayTestMsg.framed_end(2))
    _checkpoint(_seal()?, 1, "")?
    let ack = _ReplayTestMsg.check_len(_h, _ctx.sent_frames(1)?)?
    _h.assert_eq[U64](2, _ReplayTestMsg.decode_checkpointed(ack)?)
    _h.assert_eq[USize](0, _target.commands.size())
    _ctx.phase.on_sent(_ctx, _ctx.last_send_id)

  fun ref repeat_end(done: Bool) ? =>
    let head = _decision.receipt as _LedgerReceipt
    _h.assert_eq[Bool](done, head.terminal())
    _ctx.feed(_ReplayTestMsg.framed_end(2))
    if not done then flush("confirmed")? end
    _h.assert_true(_ctx.phase is _ReplayEnded)
    _h.assert_eq[USize](1, _ctx.sent_frames.size())
    _ctx.phase.on_closed(_ctx)
    let finish = _target.commands.shift()? as _WorkerFinish
    _h.assert_eq[U64](2, finish.position)
    _h.assert_eq[USize](0, _target.commands.size())

  fun ref retry_encoding() ? =>
    _h.assert_false((_decision.receipt as _LedgerReceipt).terminal())
    _ctx.feed(_ReplayTestMsg.framed_end(2))
    fail_encoding()?

  fun ref fail_encoding() ? =>
    let sent = _ctx.sent_frames.size()
    _pump()?
    let record = _target.commands.shift()? as _WorkerRecord
    _h.assert_eq[U64](0, record.frame)
    _h.assert_array_eq[U8]("b/100/3".array(), _Join(record.chunks))
    _reply(_OutputCredited)?
    _pump()?
    _h.assert_true(_ctx.phase is _ReplayClosed)
    _h.assert_eq[USize](1, _target.cancelled)
    _h.assert_eq[USize](0, _target.commands.size())
    _h.assert_eq[USize](sent, _ctx.sent_frames.size())
    let result = _owner.settled(_target, _OutputCancelled) as _ReplayResult
    _h.assert_eq[String]("output / encode failed", result.failure as String)

  fun ref flush(cut: String) ? =>
    let seal = _seal()?
    let sent = _ctx.sent_frames.size()
    for ordinal in [as U64: 1; 2].values() do
      _pump()?
      _h.assert_eq[USize](1, _target.commands.size())
      let r = _target.commands.shift()? as _WorkerRecord
      _h.assert_eq[U64](0, r.frame)
      _h.assert_eq[USize](0, r.chunks.size())
      seal.add(ordinal, r.frame, ordinal, r.chunks) as None
      if cut == "record" then return end
      _reply(_OutputCredited)?
    end
    _pump()?
    _checkpoint(seal, 2, cut)?
    _h.assert_eq[USize](sent, _ctx.sent_frames.size())
    if cut == "confirmed" then _h.assert_true(_ctx.phase is _ReplayEnded) end

  fun ref _checkpoint(seal: _SegmentSealer, cp: U64, cut: String) ? =>
    let p = _target.commands.shift()? as _WorkerPrepare
    if cp == 1 then _keys(2)? end
    _h.assert_eq[U64](cp, p.cp)
    _h.assert_eq[U64](2, p.position)
    let vote = seal.finish(2) as _LedgerReceipt
    _reply(_OutputPrepared(_ready, vote))?
    if cut == "vote" then return end
    while _steps < _ctx.scheduled_steps do
      _steps = _steps + 1
      if _steps > 64 then error end
      _ctx.phase.step_checkpoint(_ctx)
    end
    let c = _target.commands.shift()? as _WorkerCommit
    if cp == 1 then _keys(2)? end
    _h.assert_true(c.decision.receipt.matches(vote))
    if cut == "commit" then return end
    let state = _RestoreLedger(
      _decision.binding, _decision.session, vote, None) as _LedgerState
    _ready = _OutputReady(state, 4096)
    _reply(_OutputCommitted(_ready, vote))?
    if cp == 1 then _keys(2)? end

  fun ref reject_data() =>
    try
      _h.assert_eq[String](
        "input / stream already ended",
        _owner.driver_start("3".array()) as String)
    else _h.fail("accepted input after the final commit")
    end

  fun ref close() =>
    _owner.stop("cut")
    _owner.settled(_target, _OutputCancelled)

class \nodoc\ iso _TestCommittedWindowResults is pt.UnitTest
  fun name(): String => "committed/window-results"

  fun apply(h: pt.TestHelper) ? =>
    let range = Fitzroy.range_windows(6).aligned()
    _check(h, range.over(_WindowCount), "a/6/1,")?
    _check(h, range.with_slide(2).over(_WindowCount), "a/6/1,")?
    _check(h, Fitzroy.count_windows(2).over(_WindowCount), "a/1/1,")?
    _check(
      h,
      Fitzroy.ephemeral_windows(6, 2).over(_WindowCount),
      "a/18446744073709551615/1,")?
    let complete = Fitzroy.count_windows(1).over(_WindowCount)
    let full: _Driver = _job(complete, _SlideKey)?.bind()
    _Drain(h, full, "1", ["a/1/1"])?
    h.assert_eq[String]("", _PaneFixture.flush(h, full)?)
    let silent: _Driver = _job(complete, _Word)?.bind()
    _Drain(h, silent, "skip", [])?
    h.assert_eq[String]("", _PaneFixture.flush(h, silent)?)

  fun _job(
    windows: Windows[String, String, _Counter],
    key: KeyExtractor[String])
    : _CommittedSpec ?
  =>
    let input = ReplaySourceConfig[String](_Stamp, "::1", 0, "clock")
    let src = Fitzroy.replay_source[String]("Input", input)
    let valid = src.key_by(key).to_window(windows, 2, _CounterCodec)
    let app =
      Fitzroy.to_committed_sink[String](
        valid, _TestOutputText, _TestDeclaration.id())
    app._spec("A", "1") as _CommittedSpec

  fun _check(
    h: pt.TestHelper,
    windows: Windows[String, String, _Counter],
    expected: String)
    ?
  =>
    let driver: _Driver = _job(windows, _SlideKey)?.bind()
    h.assert_false(driver.flush_windows())
    _Drain(h, driver, "1", [])?
    h.assert_eq[String](expected, _PaneFixture.flush(h, driver)?)
    h.assert_true(driver.finalized())
    h.assert_false(driver.flush_windows())
