use buffered = "buffered"
use files = "files"
use pt = "pony_test"

primitive \nodoc\ _PaneFixture
  fun app(
    width: U64 = 6,
    slide: U64 = 2,
    policy: LateDataPolicyValue = _DropLate,
    delay: U64 = 0,
    codec: StateCodec[_Counter] = _CounterCodec,
    key: KeyExtractor[String] = _SlideKey,
    sink: TCPSinkEncoder[String] = _Text)
    : Application[Replayable]
  =>
    let input = ReplaySourceConfig[String](_Stamp, "::1", 0, "clock")
    let src = Fitzroy.replay_source[String]("Input", input)
    let spec = Fitzroy.range_windows(width).with_slide(slide).aligned()
      .with_delay(delay).with_late_data_policy(policy).over(_WindowCount)
    src.key_by(key).to_window(spec, 2, codec)
      .to_sink(TCPSinkConfig[String](sink, "::1", 1))

  fun restart(h: pt.TestHelper, spec: _CheckpointSpec, live: _Driver)
    : _Driver ?
  =>
    let captured = _CaptureImage
    let snap = _Checkpoint.snapshot(live, captured, 1, 1) as _Snapshot
    let steps = _FinishSnap(h, snap)?
    if live.completed() == 0 then h.assert_eq[USize](1, steps)
    else h.assert_true(steps > 1)
    end
    let input = _ReadImage(captured.data(), 7)
    let rest = _Checkpoint.restore(spec, input, 1, 1) as _Restore
    (let fresh, _) = _FinishRestore(h, rest)?
    consume fresh

  fun flush(h: pt.TestHelper, driver: _Driver): String ? =>
    let control = driver.windows() as _FinalWindow
    driver.sweep(control, 0, true)
    let result = recover trn String end
    var turns: USize = 0
    while driver.pending() do
      turns = turns + 1
      if turns > 10000 then error end
      match driver.resume()
      | let data: _SinkBuffers =>
        result.append(String.from_array(_Join(data)))
        result.push(',')
        h.assert_true(driver.written())
      | None => None
      else error
      end
    end
    h.assert_true(control.finalized())
    consume result

class \nodoc\ iso _TestReplayWindow is pt.UnitTest
  fun name(): String => "windows/replay/cuts"

  fun apply(h: pt.TestHelper) ? =>
    let spec = _PaneFixture.app()._checkpoint_spec("A", "1") as _CheckpointSpec
    for cut in [as USize: 0; 1; 2; 3; 4].values() do
      var live: _Driver = spec.bind()
      if cut == 0 then live = _PaneFixture.restart(h, spec, live)? end
      for (i, value) in ["1"; "3"; "5"; "7"].pairs() do
        let results = _CollectOutputs(h, live, value)?
        if i == 3 then h.assert_eq[String]("a/6/3", results(0)?)
        else h.assert_eq[USize](0, results.size())
        end
        if (i + 1) == cut then live = _PaneFixture.restart(h, spec, live)? end
      end
      h.assert_eq[String](
        "a/8/3,a/10/2,a/12/1,", _PaneFixture.flush(h, live)?)
      h.assert_eq[U64](4, live.completed())
      let ended = _PaneFixture.restart(h, spec, live)?
      h.assert_true((ended.windows() as _FinalWindow).finalized())
    end
    _compare(h, 10, 5, ["0"; "23"; "25"; "100"; "102"])?
    _compare(
      h, 4097, 2048, ["0"; "4"; "1"; "9"; "10"; "100"; "2048"; "4097"])?

  fun _compare(
    h: pt.TestHelper,
    width: U64,
    slide: U64,
    frames: Array[String] val)
    ?
  =>
    let spec = _PaneFixture.app(width, slide)._checkpoint_spec("A", "1")
      as _CheckpointSpec
    let base: _Driver = spec.bind()
    var live: _Driver = spec.bind()
    for frame in frames.values() do
      h.assert_array_eq[String](
        _CollectOutputs(h, base, frame)?, _CollectOutputs(h, live, frame)?)
      live = _PaneFixture.restart(h, spec, live)?
    end
    h.assert_eq[String](
      _PaneFixture.flush(h, base)?, _PaneFixture.flush(h, live)?)

class \nodoc\ iso _TestReplayWindowEnd is pt.UnitTest
  fun name(): String => "windows/replay/end"

  fun apply(h: pt.TestHelper) ? =>
    let root = files.FilePath.mkdtemp(files.FileAuth(h.env.root), "fitz-win-")?
    h.dispose_when_done(_RemoveDir(root))
    _groups(h, _SubDir(h, root, "groups")?)?
    _silent(h, _SubDir(h, root, "filtered")?, "100")?
    _silent(h, _SubDir(h, root, "suppressed")?, "1")?
    for mode in ["close"; "trailing"; "encode"].values() do
      _interrupt(h, _SubDir(h, root, mode)?, mode)?
    end
    let zero = _open(_SubDir(h, root, "zero")?, 1)?
    zero.feed(_ReplayTestMsg.framed_end(0))
    h.assert_true(zero.phase is _ReplayEnded)
    h.assert_eq[USize](0, zero.scheduled_steps)
    zero.phase.dispose(zero)
    for every in [as U64: 1; 4].values() do
      for published in [false; true].values() do
        let name': String val = every.string() + published.string()
        _fail(h, _SubDir(h, root, name')?, every, published)?
      end
      let dir = _SubDir(h, root, every.string())?
      let ctx = _open(dir, every)?
      ctx.feed(_ReplayTestMsg.framed_data(1, "1".array())?)
      _advance(ctx)?
      let before: USize = if every == 1 then 2 else 1 end
      h.assert_eq[USize](before, ctx.sent_frames.size())
      ctx.feed(_ReplayTestMsg.framed_end(1))
      _advance(ctx)?
      h.assert_eq[USize](1, ctx.sink_writes.size())
      h.assert_eq[String](
        "a/6/1", String.from_array(_Join(ctx.sink_writes(0)?)))
      h.assert_true(ctx.phase is _ReplayFlushing)
      h.assert_eq[USize](before, ctx.sent_frames.size())
      ctx.phase.dispose(ctx)

      let retrying = _open(dir, every)?
      if every == 1 then
        h.assert_eq[U64](1, retrying.completed())
      else
        h.assert_eq[U64](0, retrying.completed())
        retrying.feed(_ReplayTestMsg.framed_data(1, "1".array())?)
        _advance(retrying)?
      end
      retrying.feed(_ReplayTestMsg.framed_end(1))
      _advance(retrying)?
      h.assert_eq[USize](1, retrying.sink_writes.size())
      retrying.phase.written(retrying)
      _advance(retrying)?
      h.assert_true(retrying.phase is _ReplayEnded)
      h.assert_eq[USize](
        if every == 1 then 1 else 2 end,
        retrying.sent_frames.size())
      retrying.phase.dispose(retrying)

      let again = _open(dir, every)?
      h.assert_eq[U64](1, again.completed())
      again.feed(_ReplayTestMsg.framed_end(1))
      _advance(again)?
      h.assert_true(again.phase is _ReplayEnded)
      h.assert_eq[USize](0, again.scheduled_steps)
      h.assert_eq[USize](0, again.sink_writes.size())
      h.assert_eq[USize](1, again.sent_frames.size())
      again.phase.dispose(again)
      let append = _open(dir, every)?
      append.feed(_ReplayTestMsg.framed_data(2, "3".array())?)
      h.assert_eq[String](
        "input / stream already ended", append.failed_reason as String)
    end

  fun _groups(h: pt.TestHelper, dir: files.FilePath) ? =>
    let app = _GroupFixture.app()
    let ctx = _open(dir, 2 where app = app)?
    ctx.feed(_ReplayTestMsg.framed_data(1, "5".array())?)
    _advance(ctx)?
    ctx.feed(_ReplayTestMsg.framed_data(2, "12".array())?)
    _advance(ctx)?
    h.assert_eq[USize](2, ctx.sent_frames.size())
    h.assert_eq[USize](0, ctx.sink_writes.size())
    ctx.phase.dispose(ctx)

    for interrupt in [true; false].values() do
      let fresh = _open(dir, 2 where app = app)?
      h.assert_eq[U64](2, fresh.completed())
      fresh.feed(_ReplayTestMsg.framed_end(2))
      _advance(fresh)?
      h.assert_true(fresh.phase is _ReplayFlushing)
      h.assert_eq[USize](1, fresh.sink_writes.size())
      h.assert_eq[String](
        "a/12/3", String.from_array(_Join(fresh.sink_writes(0)?)))
      if not interrupt then
        fresh.phase.written(fresh)
        _advance(fresh)?
        h.assert_true(fresh.phase is _ReplayEnded)
      end
      h.assert_eq[USize](1, fresh.sent_frames.size())
      fresh.phase.dispose(fresh)
    end
    let ended = _open(dir, 2 where app = app)?
    ended.feed(_ReplayTestMsg.framed_end(2))
    _advance(ended)?
    h.assert_true(ended.phase is _ReplayEnded)
    h.assert_eq[USize](0, ended.sink_writes.size())
    ended.phase.dispose(ended)
    let append = _open(dir, 2 where app = app)?
    append.feed(_ReplayTestMsg.framed_data(3, "9".array())?)
    h.assert_eq[String](
      "input / stream already ended", append.failed_reason as String)

  fun _interrupt(h: pt.TestHelper, dir: files.FilePath, mode: String) ? =>
    let sink: TCPSinkEncoder[String] =
      if mode == "encode" then _WindowOverflow else _Text end
    let ctx = _open(dir, 1 where app = _PaneFixture.app(where sink = sink))?
    ctx.feed(_ReplayTestMsg.framed_data(1, "1".array())?)
    _advance(ctx)?
    ctx.feed(_ReplayTestMsg.framed_end(1))
    _advance(ctx)?
    let reason =
      match mode
      | "close" =>
        h.assert_true(ctx.phase is _ReplayFlushing)
        ctx.phase.on_closed(ctx)
        "checkpoint / source closed during final checkpoint"
      | "trailing" =>
        h.assert_true(ctx.phase is _ReplayFlushing)
        ctx.feed([1])
        "input / unexpected data after end"
      else "output / too many buffers"
      end
    h.assert_eq[String](reason, ctx.failed_reason as String)
    h.assert_true(ctx.phase is _ReplayClosed)
    let next = _open(dir, 1)?
    h.assert_eq[U64](1, next.completed())
    next.feed(_ReplayTestMsg.framed_end(1))
    _advance(next)?
    h.assert_eq[USize](1, next.sink_writes.size())
    h.assert_eq[String]("a/6/1", String.from_array(_Join(next.sink_writes(0)?)))
    next.phase.dispose(next)

  fun _silent(h: pt.TestHelper, dir: files.FilePath, value: String) ? =>
    let input = ReplaySourceConfig[String](_Stamp, "::1", 0, "clock")
    let src = Fitzroy.replay_source[String]("Input", input)
    let windows = Fitzroy.range_windows(6).with_slide(2).aligned()
      .over(_WindowCount)
    let sink = TCPSinkConfig[String](_Text, "::1", 1)
    let app = src.to[String](_PaneFilter, 1).key_by(_SilentPaneKey)
      .to_window(windows, 1, _CounterCodec).to_sink(sink)
    let ctx = _open(dir, 1 where app = app)?
    ctx.feed(_ReplayTestMsg.framed_data(1, value.array())?)
    _advance(ctx)?
    ctx.feed(_ReplayTestMsg.framed_end(1))
    h.assert_true(ctx.phase is _ReplayFlushing)
    _advance(ctx)?
    h.assert_eq[USize](0, ctx.sink_writes.size())
    h.assert_true(ctx.phase is _ReplayEnded)
    ctx.phase.dispose(ctx)
    let resumed = _open(dir, 1 where app = app)?
    h.assert_eq[U64](1, resumed.completed())
    resumed.feed(_ReplayTestMsg.framed_end(1))
    h.assert_true(resumed.phase is _ReplayEnded)
    h.assert_eq[USize](0, resumed.scheduled_steps)
    resumed.phase.dispose(resumed)

  fun _fail(
    h: pt.TestHelper,
    dir: files.FilePath,
    every: U64,
    published: Bool)
    ?
  =>
    let attempt: USize = if every == 1 then 2 else 1 end
    let ops = recover iso _WindowFailure(attempt, published) end
    let ctx = _open(dir, every, consume ops)?
    ctx.feed(_ReplayTestMsg.framed_data(1, "1".array())?)
    _advance(ctx)?
    ctx.feed(_ReplayTestMsg.framed_end(1))
    _advance(ctx)?
    ctx.phase.written(ctx)
    _advance(ctx)?
    h.assert_true((ctx.failed_reason as String).contains("injected"))
    h.assert_true(ctx.phase is _ReplayClosed)
    let next = _open(dir, every)?
    if published or (every == 1) then
      h.assert_eq[U64](1, next.completed())
    else
      h.assert_eq[U64](0, next.completed())
      next.feed(_ReplayTestMsg.framed_data(1, "1".array())?)
      _advance(next)?
    end
    next.feed(_ReplayTestMsg.framed_end(1))
    _advance(next)?
    if published then
      h.assert_eq[USize](0, next.sink_writes.size())
      h.assert_true(next.phase is _ReplayEnded)
    else
      h.assert_eq[USize](1, next.sink_writes.size())
      h.assert_true(next.phase is _ReplayFlushing)
    end
    next.phase.dispose(next)

  fun _advance(ctx: _FakeReplayContext) ? =>
    var steps: USize = 0
    while (ctx.scheduled_resumes > 0) or (ctx.scheduled_steps > 0) do
      steps = steps + 1
      if steps > 128 then error end
      if ctx.scheduled_resumes > 0 then
        ctx.scheduled_resumes = ctx.scheduled_resumes - 1
        ctx.phase.resume(ctx)
      else
        ctx.scheduled_steps = ctx.scheduled_steps - 1
        ctx.phase.step_checkpoint(ctx)
      end
    end

  fun _open(
    dir: files.FilePath,
    every: U64,
    ops: (_StoreOps iso | None) = None,
    app: Application[Replayable] = _PaneFixture.app())
    : _FakeReplayContext ?
  =>
    let spec = app._checkpoint_spec("A", "1") as _CheckpointSpec
    let session: _ReplaySession =
      match _OpenReplaySession(dir, spec, every, 1, 1, consume ops)
      | let opened: _ReplaySession iso => consume opened
      else error
      end
    while session.needs_restore() do
      match session.step_restore()
      | let _: String => error
      end
    end
    let ctx = _FakeReplayContext.prepared(session)
    ctx.inline_sent = true
    ctx.phase.on_started(ctx)
    ctx.phase.start_reading(ctx)
    ctx

class \nodoc\ iso _TestReplayWindowConfig is pt.UnitTest
  fun name(): String => "windows/replay/config"

  fun apply(h: pt.TestHelper) ? =>
    let input = ReplaySourceConfig[String](_Stamp, "::1", 0, "clock")
    let src = Fitzroy.replay_source[String]("Input", input)
    let raw = ReplaySourceConfig[String](_Word, "::1", 0, "clock")
    let untimed = Fitzroy.replay_source[String]("Input", raw)
    let base = Fitzroy.range_windows(6).with_slide(2)
    let spec = base.aligned().over(_WindowCount)
    let sink = TCPSinkConfig[String](_Text, "::1", 1)
    let prefix = "stage 1 / Count / "
    let valid = src.key_by(_Word).to_window(spec, 1, _CounterCodec)
    let committed =
      Fitzroy.to_committed_sink[String](
        valid, _Sample[String]("text", ""), _TestDeclaration.id())
    let job = committed._spec("A", "1") as _CommittedSpec
    h.assert_true(job.replay.windowed)
    h.assert_eq[String](
      "windows require one worker",
      committed._pair_identity(
        "A", "1", _CoordConnectorRole, committed._registrations()) as String)
    h.assert_eq[String](
      prefix + "windows require one worker",
      valid.to_sink(sink)._coordinated_spec(
        "A", "1", _CoordConnectorRole) as String)
    let local = src.local_key_by(_Word).to_window(spec, 1, _CounterCodec)
    let missing = src.key_by(_Word).to_window(spec, 1)
    let fallback = untimed.key_by(_Word).to_window(spec, 1, _CounterCodec)
    let random = src.key_by(_Word)
      .to_window(base.unaligned().over(_WindowCount), 1, _CounterCodec)
    h.assert_eq[String](
      prefix + "local_key_by requires a plain TCP source",
      local.to_sink(sink)._checkpoint_spec("A", "1") as String)
    h.assert_eq[String](
      prefix + "missing state codec",
      missing.to_sink(sink)._checkpoint_spec("A", "1") as String)
    h.assert_eq[String](
      prefix + "missing event time",
      fallback.to_sink(sink)._checkpoint_spec("A", "1") as String)
    h.assert_eq[String](
      prefix + "replay requires aligned windows",
      random.to_sink(sink)._checkpoint_spec("A", "1") as String)
    let a = _PaneFixture.app()._checkpoint_spec("A", "1") as _CheckpointSpec
    let blank = _PaneFixture.app(where codec = _EmptySchemaCodec)
    h.assert_eq[String](
      prefix + "empty state codec schema",
      blank._checkpoint_spec("A", "1") as String)
    let live: _Driver = a.bind()
    _CollectOutputs(h, live, "1")?
    let captured = _CaptureImage
    let snapshot = _Checkpoint.snapshot(live, captured) as _Snapshot
    _FinishSnap(h, snapshot)?
    let variants =
      [ _PaneFixture.app(6, 3)
        _PaneFixture.app(where delay = 2)
        _PaneFixture.app(where policy = _FireLate)
        _PaneFixture.app(where codec = _SecondCodec) ]
    for variant in variants.values() do
      let other = variant._checkpoint_spec("A", "1") as _CheckpointSpec
      let input' = _ReadImage(captured.data(), 7)
      h.assert_eq[String](
        "checkpoint / read / incompatible checkpoint description",
        _Checkpoint.restore(other, input') as String)
    end

class \nodoc\ iso _TestReplayWindowCodec is pt.UnitTest
  fun name(): String => "windows/replay/codec"

  fun apply(h: pt.TestHelper) ? =>
    let many: Array[ByteSeq] val = recover val Array[ByteSeq].init("", 65) end
    let large: _Bytes = recover val Array[U8].init('v', _Limits.bytes() + 1) end
    _check(h, _FailEncodeCodec, "state encode failed")?
    _check(h, _FixedChunks(many), "too many state buffers")?
    _check(h, _FixedChunks([large]), "state value too large")?
    let key =
      String.from_array(
        recover val Array[U8].init('k', _Limits.bytes()) end)
    let chunks = recover trn Array[ByteSeq].init("", 63) end
    chunks.push(key)
    let app =
      _PaneFixture.app(
        where codec = _FixedChunks(consume chunks), key = _WindowKey(key))
    let driver: _Driver = (app._checkpoint_spec("A", "1") as _CheckpointSpec)
      .bind()
    _CollectOutputs(h, driver, "1")?
    let snap = _Checkpoint.snapshot(driver, _CaptureImage) as _Snapshot
    _FinishSnap(h, snap)?
    let action = driver.start("2".array())
    h.assert_eq[String]("stage 1 / Count / key too large", action as String)

  fun _check(h: pt.TestHelper, codec: StateCodec[_Counter], reason: String) ? =>
    let app = _PaneFixture.app(where codec = codec)
    let driver: _Driver = (app._checkpoint_spec("A", "1") as _CheckpointSpec)
      .bind()
    _CollectOutputs(h, driver, "1")?
    let snap = _Checkpoint.snapshot(driver, _CaptureImage) as _Snapshot
    h.assert_eq[String](
      "checkpoint / write / stage 1 / Count / " + reason, snap.step() as String)
    h.assert_true(driver.idle())

class \nodoc\ iso _TestReplayWindowRevision is pt.UnitTest
  fun name(): String => "windows/replay/revision"

  fun apply(h: pt.TestHelper) ? =>
    let spec = _PaneFixture.app()._checkpoint_spec("A", "1") as _CheckpointSpec
    let live: _Driver = spec.bind()
    _CollectOutputs(h, live, "1")?
    let slot = live.windows() as _ReplayWindow[String, String, _Counter]
    let entries = slot.entries()
    let counter = entries as _CountEntries
    h.assert_true(counter.count_step(1) is None)
    h.assert_eq[USize](3, counter.count_step(1) as USize)
    entries.next()
    entries.next()
    entries.next()
    (_, _, let done) = entries.next()
    h.assert_true(done is _SlotEnd)
    let snap = _Checkpoint.snapshot(live, _CaptureImage) as _Snapshot
    // Bypass the paused driver to change the same pane in place.
    slot("1", 2)
    (_, _, let status) = entries.next()
    h.assert_true(status is _SlotOrderError)
    h.assert_eq[String](
      "checkpoint / write / stage 1 / Count / state modified during snapshot",
      snap.step() as String)
    h.assert_true(live.idle())

    let saving = _Checkpoint.snapshot(live, _CaptureImage, 1, 65536)
      as _Snapshot
    h.assert_true(saving.step() is _StepProgress)
    h.assert_true(saving.step() is _StepProgress)
    slot.sweep(0, true)
    h.assert_eq[String](
      "checkpoint / write / stage 1 / Count / state modified during snapshot",
      saving.step() as String)
    h.assert_true(live.idle())

    // A filtered input can advance the clock without touching any key.
    let clock: _FrameTime = _FrameTime
    let empty =
      _PaneEntries[String, String, _Counter](
        [], clock, false, _CounterCodec, _SlotRevision)
    clock.stamp(1)
    h.assert_true(empty.count_step(1) is _SlotOrderError)
    (_, _, let changed) = empty.next()
    h.assert_true(changed is _SlotOrderError)

    let restored: _Driver = spec._bind_at(1)
    let target = restored.windows() as _ReplayWindow[String, String, _Counter]
    let prior = target.entries()
    let marker = buffered.Writer
    marker.u8(1)
    marker.u64_be(0)
    marker.u64_be(0)
    h.assert_true(target.load("", _Join(marker.done())) is None)
    (_, _, let loaded) = prior.next()
    h.assert_true(loaded is _SlotOrderError)

    let zero: _Driver = spec.bind()
    let ending = zero.windows() as _ReplayWindow[String, String, _Counter]
    ending.sweep(0, true)
    let open = ending.entries()
    h.assert_true(ending.pull() is None)
    (_, _, let closed) = open.next()
    h.assert_true(closed is _SlotOrderError)

    let deferred: _Driver = spec.bind()
    _CollectOutputs(h, deferred, "1")?
    let window = deferred.windows() as _ReplayWindow[String, String, _Counter]
    window.sweep(0, true)
    let pending = window.pull() as _Pending
    let before = window.entries()
    pending.pull()
    (_, _, let advanced) = before.next()
    h.assert_true(advanced is _SlotOrderError)

    let other: _Driver = spec.bind()
    _CollectOutputs(h, other, "1")?
    _CollectOutputs(h, other, "100")?
    let input = other.windows() as _ReplayWindow[String, String, _Counter]
    // Use key a with the clock at 100 so receive returns a closure.
    let work = input("1", 3) as _Pending
    let older = input.entries()
    work.pull()
    (_, _, let changed_input) = older.next()
    h.assert_true(changed_input is _SlotOrderError)

class \nodoc\ iso _TestReplayWindowImage is pt.UnitTest
  fun name(): String => "windows/replay/image"

  fun apply(h: pt.TestHelper) ? =>
    let spec = _PaneFixture.app()._checkpoint_spec("A", "1") as _CheckpointSpec
    let modes =
      [ "empty"; "short"; "duplicate"; "grid"; "late"; "data"
        "beyond"; "high"; "limit" ]
    for mode in modes.values() do
      let captured = _CaptureImage
      let writer = _Image.writer(captured, spec.description, spec.limits, 3)
        as _ImageWriter
      if mode == "empty" then
        writer.section(0)
      else
        writer.section(if mode == "short" then 2 else 4 end)
        let w = buffered.Writer
        w.u8(0)
        w.u64_be(if mode == "high" then 7 else 5 end)
        w.u64_be(if mode == "limit" then 3 else 1 end)
        writer.entry("", w.done())
        w.u64_be(1)
        w.u64_be(
          match mode
          | "beyond" => 1
          | "high" => 7
          else 5
          end)
        w.u64_be(2)
        writer.entry("a", w.done())
        if mode != "short" then
          w.u64_be(1)
          writer.entry("\x00\x00\x00\x00\x00\x00\x00\x01", w.done())
          let stamp: U8 =
            match mode
            | "duplicate" => 1
            | "grid" => 2
            | "late" => 7
            else 3
            end
          let key: _Bytes = [0; 0; 0; 0; 0; 0; 0; stamp]
          if mode != "data" then w.u64_be(2) end
          writer.entry(String.from_array(key), w.done())
        end
      end
      h.assert_true(writer.finish() is None)
      let input = _ReadImage(captured.data(), 8)
      let restore = _Checkpoint.restore(spec, input) as _Restore
      match restore.step()
      | let reason: String =>
        h.assert_true(reason.at("checkpoint / read"))
        if mode == "limit" then
          h.assert_true(reason.contains("key limit 2"))
        end
      else h.fail(mode)
      end
    end

primitive \nodoc\ _PaneFilter
  fun name(): String => "Filter"

  fun apply(input: String): Iterator[String] =>
    let values = Array[String]
    if input != "100" then values.push(input) end
    values.values()

class \nodoc\ iso _TestReplayWindowClock is pt.UnitTest
  fun name(): String => "windows/replay/filtered-watermark"

  fun apply(h: pt.TestHelper) ? =>
    let input = ReplaySourceConfig[String](_Stamp, "::1", 0, "clock")
    let src = Fitzroy.replay_source[String]("Input", input)
    let windows = Fitzroy.range_windows(6).with_slide(2).aligned()
      .over(_WindowCount)
    let sink = TCPSinkConfig[String](_Text, "::1", 1)
    let app = src.to[String](_PaneFilter, 1).key_by(_Word)
      .to_window(windows, 1, _CounterCodec).to_sink(sink)
    let spec = app._checkpoint_spec("A", "1") as _CheckpointSpec
    let live: _Driver = spec.bind()
    _CollectOutputs(h, live, "100")?
    let fresh = _PaneFixture.restart(h, spec, live)?
    _CollectOutputs(h, fresh, "2")?
    h.assert_eq[String]("2/105/0,", _PaneFixture.flush(h, fresh)?)

class \nodoc\ _WindowFailure is _StoreOps
  var _attempt: USize
  let _published: Bool

  new create(attempt: USize, published: Bool) =>
    _attempt = attempt
    _published = published

  fun ref after_write(): (String | None) =>
    _attempt = _attempt - 1
    if (_attempt == 0) and (not _published) then "injected before rename" end

  fun ref after_sync(): (String | None) => None
  fun ref after_rename(): (String | None) => None

  fun ref after_publish(): (String | None) =>
    if (_attempt == 0) and _published then "injected after publish" end

class \nodoc\ iso _TestReplayWindowStages is pt.UnitTest
  fun name(): String => "windows/replay/stages"

  fun apply(h: pt.TestHelper) ? =>
    let input = ReplaySourceConfig[String](_Stamp, "::1", 0, "clock")
    let src = Fitzroy.replay_source[String]("Input", input)
    let windows = Fitzroy.range_windows(6).with_slide(2).aligned()
      .over(_WindowCount)
    let sink = TCPSinkConfig[String](_Text, "::1", 1)
    let app = src.key_by(_OneGroup).to(_WordTag, 1, _CounterCodec)
      .to[String](_Repeat, 2).key_by(_Word).to_window(windows, 2, _CounterCodec)
      .key_by(_OneGroup).to(_WordTag, 1, _CounterCodec).to_sink(sink)
    let spec = app._checkpoint_spec("A", "1") as _CheckpointSpec
    let live: _Driver = spec.bind()
    _CollectOutputs(h, live, "1")?
    let second = _PaneFixture.restart(h, spec, live)?
    _CollectOutputs(h, second, "3")?
    let third = _PaneFixture.restart(h, spec, second)?
    h.assert_eq[String](
      "1=1/6/6=1,3=2/8/6=2,", _PaneFixture.flush(h, third)?)
    let ended = _PaneFixture.restart(h, spec, third)?
    h.assert_eq[USize](1, ended._slot_size(0)?)
    h.assert_eq[USize](0, ended._slot_size(1)?)
    h.assert_eq[USize](1, ended._slot_size(2)?)
    let full = _PaneFixture.restart(h, spec, second)?
    let action = full.start("5".array())
    h.assert_true(action is None)
    let failure = full.resume() as String
    h.assert_true(failure.contains("key limit 2"))

class \nodoc\ iso _TestReplayWindowBudget is pt.UnitTest
  fun name(): String => "windows/replay/budget"

  fun apply(h: pt.TestHelper) ? =>
    let spec = _PaneFixture.app(64, 63)._checkpoint_spec("A", "1")
      as _CheckpointSpec
    let live: _Driver = spec.bind()
    _CollectOutputs(h, live, "0")?
    _CollectOutputs(h, live, "63")?
    let by_entry = _CaptureImage
    let by_byte = _CaptureImage
    let first = _Checkpoint.snapshot(live, by_entry, 1, 65536) as _Snapshot
    // One key to count, two headers and 64 slots to inspect.
    h.assert_eq[USize](67, _FinishSnap(h, first)?)
    let second = _Checkpoint.snapshot(live, by_byte, 128, 1) as _Snapshot
    h.assert_eq[USize](5, _FinishSnap(h, second)?)
    h.assert_array_eq[U8](by_entry.data(), by_byte.data())

    let sparse = _PaneFixture.app(4097, 2048)._checkpoint_spec("A", "1")
      as _CheckpointSpec
    let tree: _Driver = sparse.bind()
    for event in ["1"; "3"; "100"].values() do
      _CollectOutputs(h, tree, event)?
    end
    let output = _CaptureImage
    let image = _Checkpoint.snapshot(tree, output, 1, 65536) as _Snapshot
    // Count two keys and three leaves, then write six entries.
    h.assert_eq[USize](11, _FinishSnap(h, image)?)
    let fresh = _PaneFixture.restart(h, sparse, tree)?
    h.assert_eq[String]("a/4097/2,b/4196/3,", _PaneFixture.flush(h, fresh)?)

class \nodoc\ iso _TestReplayWindowLate is pt.UnitTest
  fun name(): String => "windows/replay/late"

  fun apply(h: pt.TestHelper) ? =>
    let policies: Array[LateDataPolicyValue] val = [_FireLate; _PlaceLate]
    for policy in policies.values() do
      let input = ReplaySourceConfig[String](_Stamp, "::1", 0, "clock")
      let src = Fitzroy.replay_source[String]("Input", input)
      let windows = Fitzroy.range_windows(6).with_slide(2).with_delay(1)
        .aligned().with_late_data_policy(policy).over(_WindowCount)
      let sink = TCPSinkConfig[String](_Text, "::1", 1)
      let app = src.key_by(_OneGroup).to_window(windows, 1, _CounterCodec)
        .to_sink(sink)
      let spec = app._checkpoint_spec("A", "1") as _CheckpointSpec
      let base: _Driver = spec.bind()
      var live: _Driver = spec.bind()
      for event in ["10"; "14"; "17"; "1"].values() do
        let events = _CollectOutputs(h, live, event)?
        h.assert_array_eq[String](_CollectOutputs(h, base, event)?, events)
        if event == "1" then
          if policy is _FireLate then
            h.assert_eq[String]("group/1/1", events(0)?)
          else h.assert_eq[USize](0, events.size())
          end
        end
        live = _PaneFixture.restart(h, spec, live)?
      end
      h.assert_eq[String](
        _PaneFixture.flush(h, base)?, _PaneFixture.flush(h, live)?)
    end

    let all: Array[LateDataPolicyValue] val = [_DropLate; _FireLate; _PlaceLate]
    for policy in all.values() do
      let spec = _PaneFixture.app(6, 2, policy)._checkpoint_spec("A", "1")
        as _CheckpointSpec
      let live: _Driver = spec.bind()
      // Key b advances the watermark. Key a next opens at 96.
      _CollectOutputs(h, live, "10")?
      _CollectOutputs(h, live, "100")?
      let closed = _CollectOutputs(h, live, "1")?
      h.assert_eq[String]("a/15/2", closed(0)?)
      if policy is _FireLate then
        h.assert_eq[String]("a/1/1", closed(3)?)
      else h.assert_eq[USize](3, closed.size())
      end
      let fresh = _PaneFixture.restart(h, spec, live)?
      let expected =
        if policy is _PlaceLate then "a/101/1,b/105/3,"
        else "b/105/3,"
        end
      h.assert_eq[String](expected, _PaneFixture.flush(h, fresh)?)
      if policy isnt _PlaceLate then _reject(h, spec)? end
    end

  fun _reject(h: pt.TestHelper, spec: _CheckpointSpec) ? =>
    let captured = _CaptureImage
    let writer = _Image.writer(captured, spec.description, spec.limits, 3)
      as _ImageWriter
    writer.section(3)
    let w = buffered.Writer
    w.u8(0)
    w.u64_be(100)
    w.u64_be(1)
    writer.entry("", w.done())
    w.u64_be(96)
    w.u64_be(1)
    w.u64_be(1)
    writer.entry("a", w.done())
    w.u64_be(1)
    writer.entry("\x00\x00\x00\x00\x00\x00\x00\x60", w.done())
    h.assert_true(writer.finish() is None)
    let input = _ReadImage(captured.data(), 8)
    let restore = _Checkpoint.restore(spec, input) as _Restore
    match restore.step()
    | let reason: String => h.assert_true(reason.at("checkpoint / read"))
    else h.fail("accepted a pane beyond the highest event")
    end

primitive \nodoc\ _SilentPaneKey
  fun apply(input: String): String => "skip"

primitive \nodoc\ _WindowOverflow
  fun apply(input: String, writer: buffered.Writer): Array[ByteSeq] val =>
    recover val Array[ByteSeq].init("", 65) end

class \nodoc\ val _WindowKey
  let _key: String

  new val create(key: String) => _key = key

  fun apply(input: String): String =>
    if input == "1" then _key else _key + "x" end
