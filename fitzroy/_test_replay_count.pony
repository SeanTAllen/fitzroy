use buffered = "buffered"
use pt = "pony_test"

primitive \nodoc\ _GroupFixture
  fun app(
    count: USize = 3,
    key: KeyExtractor[String] = _SlideKey,
    codec: StateCodec[_Counter] = _CounterCodec)
    : Application[Replayable]
  =>
    let input = ReplaySourceConfig[String](_Stamp, "::1", 0, "clock")
    let src = Fitzroy.replay_source[String]("Input", input)
    let groups = Fitzroy.count_windows(count).over(_WindowCount)
    src.key_by(key).to_window(groups, 2, codec)
      .to_sink(TCPSinkConfig[String](_Text, "::1", 1))

class \nodoc\ iso _TestReplayCount is pt.UnitTest
  fun name(): String => "windows/replay-count/cuts"

  fun apply(h: pt.TestHelper) ? =>
    let spec = _GroupFixture.app()._checkpoint_spec("A", "1") as _CheckpointSpec
    for cut in [as USize: 0; 1; 2; 3; 4; 5].values() do
      var live: _Driver = spec.bind()
      if cut == 0 then live = _PaneFixture.restart(h, spec, live)? end
      for (i, value) in ["10"; "100"; "20"; "1"; "9"].pairs() do
        let results = _CollectOutputs(h, live, value)?
        if i == 3 then
          h.assert_eq[USize](1, results.size())
          h.assert_eq[String]("a/1/5", results(0)?)
        else h.assert_eq[USize](0, results.size())
        end
        if (i + 1) == cut then live = _PaneFixture.restart(h, spec, live)? end
      end
      h.assert_eq[String]("b/100/3,a/100/1,", _PaneFixture.flush(h, live)?)
      h.assert_eq[U64](5, live.completed())
      let ended = _PaneFixture.restart(h, spec, live)?
      h.assert_true((ended.windows() as _FinalWindow).finalized())
    end
    let one = _GroupFixture.app(1)._checkpoint_spec("A", "1") as _CheckpointSpec
    let fresh: _Driver = one.bind()
    _Drain(h, fresh, "2", ["a/2/1"])?
    let last = _PaneFixture.restart(h, one, fresh)?
    _Drain(h, last, "1", ["a/1/1"])?
    h.assert_eq[String]("", _PaneFixture.flush(h, last)?)
    let single = _PaneFixture.restart(h, one, fresh)?
    let slot = single.windows() as _FinalWindow
    slot.sweep(0, true)
    h.assert_true(slot.pull() is None)
    h.assert_true(slot.finalized())

    let quiet = _GroupFixture.app(2, _Word)
      ._checkpoint_spec("A", "1") as _CheckpointSpec
    let start: _Driver = quiet.bind()
    _Drain(h, start, "1", [])?
    _Drain(h, start, "skip", [])?
    _Drain(h, start, "skip", [])?
    let again = _PaneFixture.restart(h, quiet, start)?
    _Drain(h, again, "skip", [])?
    h.assert_eq[String](
      "1/" + U64.max_value().string() + "/1,", _PaneFixture.flush(h, again)?)

class \nodoc\ iso _TestReplayCountClock is pt.UnitTest
  fun name(): String => "windows/replay-count/watermarks"

  fun apply(h: pt.TestHelper) ? =>
    let input = ReplaySourceConfig[String](_Stamp, "::1", 0, "clock")
    let src = Fitzroy.replay_source[String]("Input", input)
    let windows = Fitzroy.count_windows(3).over(_WindowCount)
    let sink = TCPSinkConfig[String](_Text, "::1", 1)
    let app = src.to[String](_PaneFilter, 1).key_by(_SlideKey)
      .to_window(windows, 1, _CounterCodec).to_sink(sink)
    let spec = app._checkpoint_spec("A", "1") as _CheckpointSpec
    let filtered: _Driver = spec.bind()
    _Drain(h, filtered, "100", [])?
    let restored = _PaneFixture.restart(h, spec, filtered)?
    _Drain(h, restored, "1", [])?
    h.assert_eq[String]("a/100/1,", _PaneFixture.flush(h, restored)?)
    for more in [false; true].values() do
      let live: _Driver = spec.bind()
      _Drain(h, live, "12", [])?
      _Drain(h, live, "100", [])?
      let fresh = _PaneFixture.restart(h, spec, live)?
      if more then
        _Drain(h, fresh, "1", [])?
        h.assert_eq[String]("a/100/3,", _PaneFixture.flush(h, fresh)?)
      else
        h.assert_eq[String]("a/12/2,", _PaneFixture.flush(h, fresh)?)
      end
    end
    let twice = src.to[String](_Repeat, 2).collect()
      .to_window(windows, 1, _CounterCodec).to_sink(sink)
    let groups = twice._checkpoint_spec("A", "1") as _CheckpointSpec
    let first: _Driver = groups.bind()
    _Drain(h, first, "7", [])?
    let next = _PaneFixture.restart(h, groups, first)?
    let max = U64.max_value().string()
    _Drain(h, next, max, ["collect-key-0/" + max + "/22"])?
    h.assert_eq[String](
      "collect-key-0/" + max + "/20,", _PaneFixture.flush(h, next)?)

class \nodoc\ iso _TestReplayCountImage is pt.UnitTest
  fun name(): String => "windows/replay-count/image"

  fun apply(h: pt.TestHelper) ? =>
    let keyed = _GroupFixture.app()._checkpoint_spec("A", "1")
      as _CheckpointSpec
    let config = ReplaySourceConfig[String](_Stamp, "::1", 0, "clock")
    let src = Fitzroy.replay_source[String]("Input", config)
    let windows = Fitzroy.count_windows(3).over(_WindowCount)
    let app = src.collect().to_window(windows, 2, _CounterCodec)
      .to_sink(TCPSinkConfig[String](_Text, "::1", 1))
    let collected = app._checkpoint_spec("A", "1") as _CheckpointSpec
    let modes =
      [ "empty"; "short"; "duplicate"; "clock"; "marker"; "final"
        "count"; "data"; "limit"; "value-key"; "header"; "key-size"
        "no-keys"; "collect" ]
    for mode in modes.values() do
      let spec = if mode == "collect" then collected else keyed end
      let captured = _CaptureImage
      let writer = _Image.writer(captured, spec.description, spec.limits, 3)
        as _ImageWriter
      if mode == "empty" then
        writer.section(0)
      else
        let pairs: U64 =
          match mode
          | "duplicate" => 2
          | "no-keys" => 0
          else 1
          end
        writer.section(if mode == "short" then 2 else 1 + (2 * pairs) end)
        let w = buffered.Writer
        w.u8(
          match mode
          | "marker" => 2
          | "final" => 1
          else 0
          end)
        w.u64_be(7)
        w.u64_be(if mode == "clock" then 8 else 7 end)
        w.u64_be(if mode == "limit" then 3 else pairs end)
        writer.entry(if mode == "header" then "a" else "" end, w.done())
        var i: U64 = 0
        while i < pairs do
          if mode != "key-size" then
            w.u64_be(if mode == "count" then 3 else 1 end)
          end
          writer.entry("a", w.done())
          if mode != "short" then
            if mode != "data" then w.u64_be(1) end
            writer.entry(if mode == "value-key" then "x" else "" end, w.done())
          end
          i = i + 1
        end
      end
      h.assert_true(writer.finish() is None)
      let input = _ReadImage(captured.data(), 8)
      let restore = _Checkpoint.restore(spec, input) as _Restore
      let reason = restore.step() as String
      let prefix = "checkpoint / read / "
      let expected =
        match mode
        | "empty" | "short" => "incomplete window state"
        | "limit" => "stage 1 / Count / key limit 2"
        | "duplicate" => "stage 1 / Count / duplicate key"
        else "stage 1 / Count / state decode failed"
        end
      h.assert_eq[String](prefix + expected, reason where msg = mode)
    end

class \nodoc\ iso _TestReplayCountConfig is pt.UnitTest
  fun name(): String => "windows/replay-count/config"

  fun apply(h: pt.TestHelper) ? =>
    let raw = ReplaySourceConfig[String](_Word, "::1", 0, "clock")
    let src = Fitzroy.replay_source[String]("Input", raw)
    let windows = Fitzroy.count_windows(3).over(_WindowCount)
    let sink = TCPSinkConfig[String](_Text, "::1", 1)
    let app = src.key_by(_SlideKey).to_window(windows, 2, _CounterCodec)
    h.assert_eq[String](
      "stage 1 / Count / missing event time",
      app.to_sink(sink)._checkpoint_spec("A", "1") as String)
    let input = ReplaySourceConfig[String](_Stamp, "::1", 0, "clock")
    let timed = Fitzroy.replay_source[String]("Input", input)
    let all = timed.collect().to_window(windows, 2, _CounterCodec).to_sink(sink)
    let spec = _GroupFixture.app()._checkpoint_spec("A", "1") as _CheckpointSpec
    let live: _Driver = spec.bind()
    _Drain(h, live, "1", [])?
    let captured = _CaptureImage
    let snap = _Checkpoint.snapshot(live, captured) as _Snapshot
    _FinishSnap(h, snap)?
    let variants =
      [ _GroupFixture.app(4)
        _GroupFixture.app(where codec = _SecondCodec)
        all ]
    for variant in variants.values() do
      let other = variant._checkpoint_spec("A", "1") as _CheckpointSpec
      let reader = _ReadImage(captured.data(), 7)
      h.assert_eq[String](
        "checkpoint / read / incompatible checkpoint description",
        _Checkpoint.restore(other, reader) as String)
    end
    let saving = _Checkpoint.snapshot(live, _CaptureImage, 1, 65536)
      as _Snapshot
    h.assert_true(saving.step() is _StepProgress)
    let slot = live.windows() as _FinalWindow
    slot.sweep(0, true)
    h.assert_eq[String](
      "checkpoint / write / stage 1 / Count / state modified during snapshot",
      saving.step() as String)
    h.assert_true(live.idle())
    let limit = _GroupFixture.app(where key = _Word)
    let driver: _Driver = (limit._checkpoint_spec("A", "1") as _CheckpointSpec)
      .bind()
    _Drain(h, driver, "1", [])?
    _Drain(h, driver, "2", [])?
    _Drain(h, driver, "3", [], "stage 1 / Count / key limit 2")?
    let many: Array[ByteSeq] val = recover val Array[ByteSeq].init("", 65) end
    let large: _Bytes = recover val Array[U8].init('v', _Limits.bytes() + 1) end
    _check(h, _FailEncodeCodec, "state encode failed")?
    _check(h, _FixedChunks(many), "too many state buffers")?
    _check(h, _FixedChunks([large]), "state value too large")?
    let huge = _WindowKey(String.from_array(large))
    let keys = _GroupFixture.app(where key = huge)
    let full: _Driver = (keys._checkpoint_spec("A", "1") as _CheckpointSpec)
      .bind()
    _Drain(h, full, "1", [], "stage 1 / Count / key too large")?

  fun _check(h: pt.TestHelper, codec: StateCodec[_Counter], reason: String) ? =>
    let failing = _GroupFixture.app(where codec = codec)
    let bad: _Driver = (failing._checkpoint_spec("A", "1") as _CheckpointSpec)
      .bind()
    _Drain(h, bad, "1", [])?
    let write = _Checkpoint.snapshot(bad, _CaptureImage) as _Snapshot
    h.assert_eq[String](
      "checkpoint / write / stage 1 / Count / " + reason,
      write.step() as String)
    h.assert_true(bad.idle())
