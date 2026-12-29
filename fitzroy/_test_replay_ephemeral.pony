use buffered = "buffered"
use pt = "pony_test"

primitive \nodoc\ _EphemeralFixture
  fun app(
    trigger: U64 = 10,
    post: U64 = 5,
    delay: U64 = 0,
    policy: EphemeralLateDataPolicyValue = _FireLate,
    key: KeyExtractor[String] = _SlideKey,
    codec: StateCodec[_Counter] = _CounterCodec)
    : Application[Replayable]
  =>
    let input = ReplaySourceConfig[String](_Stamp, "::1", 0, "clock")
    let src = Fitzroy.replay_source[String]("Input", input)
    let windows = Fitzroy.ephemeral_windows(trigger, post).with_delay(delay)
      .with_late_data_policy(policy).over(_WindowCount)
    src.key_by(key).to_window(windows, 2, codec)
      .to_sink(TCPSinkConfig[String](_Text, "::1", 1))

class \nodoc\ iso _TestReplayEphemeral is pt.UnitTest
  fun name(): String => "windows/replay-ephemeral/cuts"

  fun apply(h: pt.TestHelper) ? =>
    let max = U64.max_value().string()
    let policies = [as EphemeralLateDataPolicyValue: _FireLate; _DropLate]
    for policy in policies.values() do
      let app = _EphemeralFixture.app(where policy = policy)
      let spec = app._checkpoint_spec("A", "1") as _CheckpointSpec
      let frames = ["2"; "12"; "13"; "0"; "100"; "3"; "1"]
      for cut in [as USize: 0; 1; 2; 3; 4; 5; 6; 7].values() do
        var live: _Driver = spec.bind()
        if cut == 0 then live = _PaneFixture.restart(h, spec, live)? end
        for (i, value) in frames.pairs() do
          if i == 2 then
            _Drain(h, live, value, ["a/13/5"])?
          elseif ((i == 3) or (i == 5)) and (policy is _FireLate) then
            _Drain(h, live, value, ["a/" + value + "/1"])?
          else _Drain(h, live, value, [])?
          end
          if (i + 1) == cut then live = _PaneFixture.restart(h, spec, live)? end
        end
        h.assert_eq[String](
          "b/" + max + "/3,a/" + max + "/1,", _PaneFixture.flush(h, live)?)
        let ended = _PaneFixture.restart(h, spec, live)?
        h.assert_true((ended.windows() as _FinalWindow).finalized())
      end
    end

    let fixed = _EphemeralFixture.app(where post = 0)
    let spec = fixed._checkpoint_spec("A", "1") as _CheckpointSpec
    let start: _Driver = spec.bind()
    _Drain(h, start, "1", [])?
    _Drain(h, start, "11", [])?
    let at = _PaneFixture.restart(h, spec, start)?
    _Drain(h, at, "12", ["a/12/5"])?
    let empty = _PaneFixture.restart(h, spec, at)?
    _Drain(h, empty, "0", [])?
    let again = _PaneFixture.restart(h, spec, empty)?
    _Drain(h, again, "22", [])?
    _Drain(h, again, "23", ["a/23/5"])?

class \nodoc\ iso _TestReplayEphemeralEdges is pt.UnitTest
  fun name(): String => "windows/replay-ephemeral/edges"

  fun apply(h: pt.TestHelper) ? =>
    let app = _EphemeralFixture.app(where post = 2)
    let spec = app._checkpoint_spec("A", "1") as _CheckpointSpec
    let live: _Driver = spec.bind()
    _Drain(h, live, "1", [])?
    _Drain(h, live, "12", ["a/12/3"])?
    let next = _PaneFixture.restart(h, spec, live)?
    _Drain(h, next, "0", ["a/0/1"])?
    h.assert_eq[String]("", _PaneFixture.flush(h, next)?)

    let blank =
      _EphemeralFixture.app(where key = _Word, codec = _FixedChunks([]))
    let empty = blank._checkpoint_spec("A", "1") as _CheckpointSpec
    let start: _Driver = empty.bind()
    _Drain(h, start, "", [])?
    let fresh = _PaneFixture.restart(h, empty, start)?
    _Drain(h, fresh, "1", [])?
    let max = U64.max_value().string()
    h.assert_eq[String](
      "/" + max + "/0,1/" + max + "/1,", _PaneFixture.flush(h, fresh)?)

    let windows = Fitzroy.ephemeral_windows(10, 5).over(_WindowCount)
    let limit = (USize.max_value() / 2) + 1
    let stage = windows._stage(1, limit, "v1", false)
    h.assert_eq[USize](USize.max_value(), stage.limit())

class \nodoc\ iso _TestReplayEphemeralClock is pt.UnitTest
  fun name(): String => "windows/replay-ephemeral/watermark"

  fun apply(h: pt.TestHelper) ? =>
    let input = ReplaySourceConfig[String](_Stamp, "::1", 0, "clock")
    let src = Fitzroy.replay_source[String]("Input", input)
    let windows = Fitzroy.ephemeral_windows(10, 5).over(_WindowCount)
    let sink = TCPSinkConfig[String](_Text, "::1", 1)
    let app = src.to[String](_PaneFilter, 1).collect()
      .to_window(windows, 1, _CounterCodec).to_sink(sink)
    let spec = app._checkpoint_spec("A", "1") as _CheckpointSpec
    let start: _Driver = spec.bind()
    _Drain(h, start, "1", [])?
    _Drain(h, start, "100", [])?
    let next = _PaneFixture.restart(h, spec, start)?
    _Drain(h, next, "2", ["collect-key-0/100/2"])?
    let max = U64.max_value().string()
    _Drain(h, next, max, [])?
    let last = _PaneFixture.restart(h, spec, next)?
    h.assert_eq[String](
      "collect-key-0/" + max + "/20,", _PaneFixture.flush(h, last)?)

    let app2 = _EphemeralFixture.app(where key = _Word)
    let keyed = app2._checkpoint_spec("A", "1") as _CheckpointSpec
    let limited: _Driver = keyed.bind()
    _Drain(h, limited, "1", [])?
    _Drain(h, limited, "22", [])?
    let full = _PaneFixture.restart(h, keyed, limited)?
    _Drain(h, full, "30", [], "stage 1 / Count / key limit 2")?
    let reuse = _PaneFixture.restart(h, keyed, limited)?
    _Drain(h, reuse, "1", ["1/22/2"])?
    _Drain(h, reuse, "30", [])?
    h.assert_eq[String](
      "22/" + max + "/2,30/" + max + "/2,", _PaneFixture.flush(h, reuse)?)

class \nodoc\ iso _TestReplayEphemeralImage is pt.UnitTest
  fun name(): String => "windows/replay-ephemeral/image"

  fun apply(h: pt.TestHelper) ? =>
    let app = _EphemeralFixture.app()
    let spec = app._checkpoint_spec("A", "1") as _CheckpointSpec
    let source = ReplaySourceConfig[String](_Stamp, "::1", 0, "clock")
    let src = Fitzroy.replay_source[String]("Input", source)
    let windows = Fitzroy.ephemeral_windows(10, 5).over(_WindowCount)
    let collected = src.collect().to_window(windows, 2, _CounterCodec)
      .to_sink(TCPSinkConfig[String](_Text, "::1", 1))
    let all = collected._checkpoint_spec("A", "1") as _CheckpointSpec
    let one = _EphemeralFixture.app(where post = 1)
      ._checkpoint_spec("A", "1") as _CheckpointSpec
    let modes =
      [ "missing"; "short"; "duplicate"; "future"; "marker"; "final"
        "flag"; "data"; "limit"; "value-key"; "header"; "key-size"
        "early"; "order"; "extra"; "length"; "collect"; "expired" ]
    for mode in modes.values() do
      let target =
        match mode
        | "collect" => all
        | "expired" => one
        else spec
        end
      let captured = _CaptureImage
      let writer = _Image.writer(captured, target.description, target.limits, 3)
        as _ImageWriter
      if mode == "missing" then
        writer.section(0)
      else
        let two = (mode == "duplicate") or (mode == "order")
        let fired = (mode == "early") or (mode == "expired")
        let single = (mode == "short") or fired
        writer.section(if two then 4 elseif single then 2 else 3 end)
        let w = buffered.Writer
        w.u8(
          match mode
          | "marker" => 2
          | "final" => 1
          else 0
          end)
        w.u64_be(12)
        w.u64_be(
          if two then 2
          elseif mode == "limit" then 3
          elseif mode == "extra" then 0
          else 1
          end)
        if mode == "length" then w.u8(0) end
        writer.entry(if mode == "header" then "a" else "" end, w.done())
        if two then
          w.u64_be(1)
          w.u8(1)
          writer.entry(if mode == "duplicate" then "a" else "b" end, w.done())
        end
        if mode != "key-size" then
          w.u64_be(
            if mode == "future" then 13
            elseif mode == "order" then 0
            elseif mode == "expired" then 1
            else 2
            end)
        end
        w.u8(
          if mode == "flag" then 2
          elseif fired then 1
          else 0
          end)
        writer.entry("a", w.done())
        if not single then
          if mode != "data" then w.u64_be(1) end
          writer.entry(if mode == "value-key" then "x" else "" end, w.done())
        end
      end
      h.assert_true(writer.finish() is None)
      let input = _ReadImage(captured.data(), 8)
      let restore = _Checkpoint.restore(target, input) as _Restore
      let reason = restore.step() as String
      let expected =
        match mode
        | "missing" | "short" => "incomplete window state"
        | "limit" => "stage 1 / Count / key limit 2"
        | "duplicate" => "stage 1 / Count / duplicate key"
        else "stage 1 / Count / state decode failed"
        end
      h.assert_eq[String](
        "checkpoint / read / " + expected, reason where msg = mode)
    end

class \nodoc\ iso _TestReplayEphemeralConfig is pt.UnitTest
  fun name(): String => "windows/replay-ephemeral/config"

  fun apply(h: pt.TestHelper) ? =>
    let raw = ReplaySourceConfig[String](_Word, "::1", 0, "clock")
    let src = Fitzroy.replay_source[String]("Input", raw)
    let windows = Fitzroy.ephemeral_windows(10, 5)
      .with_late_data_policy(_FireLate).over(_WindowCount)
    let sink = TCPSinkConfig[String](_Text, "::1", 1)
    let app = src.key_by(_SlideKey).to_window(windows, 2, _CounterCodec)
    h.assert_eq[String](
      "stage 1 / Count / missing event time",
      app.to_sink(sink)._checkpoint_spec("A", "1") as String)
    let input = ReplaySourceConfig[String](_Stamp, "::1", 0, "clock")
    let timed = Fitzroy.replay_source[String]("Input", input)
    let all = timed.collect().to_window(windows, 2, _CounterCodec).to_sink(sink)
    let spec =
      _EphemeralFixture.app()._checkpoint_spec("A", "1") as _CheckpointSpec
    let live: _Driver = spec.bind()
    _Drain(h, live, "1", [])?
    let captured = _CaptureImage
    let snap = _Checkpoint.snapshot(live, captured) as _Snapshot
    _FinishSnap(h, snap)?
    let variants =
      [ _EphemeralFixture.app(11)
        _EphemeralFixture.app(where post = 4)
        _EphemeralFixture.app(where delay = 1)
        _EphemeralFixture.app(where policy = _DropLate)
        _EphemeralFixture.app(where codec = _SecondCodec)
        all ]
    for variant in variants.values() do
      let other = variant._checkpoint_spec("A", "1") as _CheckpointSpec
      let reader = _ReadImage(captured.data(), 7)
      h.assert_eq[String](
        "checkpoint / read / incompatible checkpoint description",
        _Checkpoint.restore(other, reader) as String)
    end
    let session = live.windows() as _ReplayEphemeral[String, String, _Counter]
    let entries = session.entries() as _CountEntries
    h.assert_true(entries.count_step(1) is None)
    h.assert_eq[USize](3, entries.count_step(1) as USize)
    entries.next()
    let saving = _Checkpoint.snapshot(live, _CaptureImage, 1, 65536)
      as _Snapshot
    h.assert_true(saving.step() is _StepProgress)
    let slot = live.windows() as _FinalWindow
    slot.sweep(0, true)
    (_, _, let issue) = entries.next()
    h.assert_true(issue is _SlotOrderError)
    h.assert_eq[String](
      "checkpoint / write / stage 1 / Count / state modified during snapshot",
      saving.step() as String)
    h.assert_true(live.idle())
    let many: Array[ByteSeq] val = recover val Array[ByteSeq].init("", 65) end
    let large: _Bytes = recover val Array[U8].init('v', _Limits.bytes() + 1) end
    _check(h, _FailEncodeCodec, "state encode failed")?
    _check(h, _FixedChunks(many), "too many state buffers")?
    _check(h, _FixedChunks([large]), "state value too large")?
    let huge = _WindowKey(String.from_array(large))
    let keys = _EphemeralFixture.app(where key = huge)
    let full: _Driver = (keys._checkpoint_spec("A", "1") as _CheckpointSpec)
      .bind()
    _Drain(h, full, "1", [], "stage 1 / Count / key too large")?

  fun _check(h: pt.TestHelper, codec: StateCodec[_Counter], reason: String) ? =>
    let failing = _EphemeralFixture.app(where codec = codec)
    let bad: _Driver = (failing._checkpoint_spec("A", "1") as _CheckpointSpec)
      .bind()
    _Drain(h, bad, "1", [])?
    let write = _Checkpoint.snapshot(bad, _CaptureImage) as _Snapshot
    h.assert_eq[String](
      "checkpoint / write / stage 1 / Count / " + reason,
      write.step() as String)
    h.assert_true(bad.idle())
