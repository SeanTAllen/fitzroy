use buffered = "buffered"
use crypto = "crypto"
use files = "files"
use pt = "pony_test"
use time = "time"

class \nodoc\ iso _TestCheckpointDriver is pt.UnitTest
  fun name(): String => "checkpoint/driver-gate"

  fun apply(h: pt.TestHelper) ? =>
    let single = _Driver(_Words().bind(_Write[String](_Text)))
    h.assert_eq[U64](0, single.records())
    h.assert_eq[U64](0, single.completed())
    h.assert_true(single.idle())
    h.assert_false(single.paused())
    h.assert_false(single.blocked())
    let p0 = single.pause() as _DriverPause
    h.assert_eq[U64](0, p0.position)
    h.assert_true(single.paused())
    h.assert_true(single.is_paused(p0))
    h.assert_false(single.idle())
    h.assert_true(single.blocked())
    h.assert_true(single.pause() is _DriverPaused)
    h.assert_true(single.resume() is None)
    h.assert_false(single.written())
    h.assert_true(single.unpause(p0))
    h.assert_false(single.unpause(p0))
    h.assert_false(single.paused())
    h.assert_false(single.is_paused(p0))
    h.assert_true(single.idle())

    _Value(h, single.start("one".array()) as Array[ByteSeq] val, "one")
    h.assert_eq[U64](1, single.records())
    h.assert_eq[U64](0, single.completed())
    h.assert_false(single.idle())
    h.assert_true(single.pause() is _DriverBusy)
    h.assert_true(single.written())
    h.assert_eq[U64](1, single.completed())
    h.assert_true(single.idle())
    let p1 = single.pause() as _DriverPause
    h.assert_eq[U64](1, p1.position)
    h.assert_false(single.is_paused(p0))
    h.assert_false(single.unpause(p0))
    h.assert_true(single.is_paused(p1))
    let peer = _Driver(_Words().bind(_Write[String](_Text)), 1)
    let peer_p = peer.pause() as _DriverPause
    h.assert_false(single.is_paused(peer_p))
    h.assert_false(single.unpause(peer_p))
    h.assert_false(peer.is_paused(p1))
    h.assert_false(peer.unpause(p1))
    h.assert_true(peer.unpause(peer_p))
    h.assert_eq[String]("checkpoint / incomplete", single.close() as String)
    h.assert_false(single.paused())
    h.assert_false(single.is_paused(p1))
    h.assert_false(single.unpause(p1))
    h.assert_true(single.pause() is _DriverStopped)

    let split = _Split[String, String](_Words(), _Parts, 4)
    let expanded = _Driver(split.bind(_Write[String](_Text)))
    h.assert_true(expanded.start("a,b".array()) is None)
    h.assert_eq[U64](1, expanded.records())
    h.assert_eq[U64](0, expanded.completed())
    h.assert_false(expanded.idle())
    h.assert_true(expanded.pause() is _DriverBusy)
    _Value(h, expanded.resume() as Array[ByteSeq] val, "a")
    h.assert_true(expanded.pause() is _DriverBusy)
    h.assert_true(expanded.written())
    h.assert_eq[U64](0, expanded.completed())
    h.assert_true(expanded.pause() is _DriverBusy)
    _Value(h, expanded.resume() as Array[ByteSeq] val, "b")
    h.assert_true(expanded.written())
    h.assert_eq[U64](0, expanded.completed())
    h.assert_true(expanded.pause() is _DriverBusy)
    h.assert_true(expanded.resume() is None)
    h.assert_false(expanded.pending())
    h.assert_eq[U64](1, expanded.completed())
    let pe = expanded.pause() as _DriverPause
    h.assert_eq[U64](1, pe.position)
    h.assert_true(expanded.unpause(pe))

    let nested = _Driver(_Nested(7).bind(_Write[String](_Text)))
    h.assert_true(nested.start("a,b".array()) is None)
    h.assert_true(nested.resume() is None)
    _Value(h, nested.resume() as Array[ByteSeq] val, "a")
    h.assert_true(nested.written())
    h.assert_true(nested.resume() is None)
    h.assert_true(nested.pending())
    h.assert_eq[U64](0, nested.completed())
    h.assert_true(nested.pause() is _DriverBusy)
    h.assert_true(nested.resume() is None)
    _Value(h, nested.resume() as Array[ByteSeq] val, "b")
    h.assert_true(nested.written())
    h.assert_true(nested.resume() is None)
    h.assert_true(nested.pending())
    h.assert_eq[U64](0, nested.completed())
    h.assert_true(nested.resume() is None)
    h.assert_false(nested.pending())
    h.assert_eq[U64](1, nested.completed())
    h.assert_eq[U64](1, (nested.pause() as _DriverPause).position)

    let direct_sup = _Driver(_Words().bind(_Write[String](_SuppressText)))
    h.assert_true(direct_sup.start("x".array()) is None)
    h.assert_false(direct_sup.pending())
    h.assert_eq[U64](1, direct_sup.records())
    h.assert_eq[U64](1, direct_sup.completed())
    h.assert_eq[U64](1, (direct_sup.pause() as _DriverPause).position)

    let zero_split = _Split[String, String](_Words(), _Skip, 4)
    let split_sup = _Driver(zero_split.bind(_Write[String](_Text)))
    h.assert_true(split_sup.start("x".array()) is None)
    h.assert_true(split_sup.pending())
    h.assert_eq[U64](1, split_sup.records())
    h.assert_eq[U64](0, split_sup.completed())
    h.assert_true(split_sup.pause() is _DriverBusy)
    h.assert_true(split_sup.resume() is None)
    h.assert_false(split_sup.pending())
    h.assert_eq[U64](1, split_sup.completed())
    h.assert_eq[U64](1, (split_sup.pause() as _DriverPause).position)

    let fail_start =
      _Driver(
        _Split[String, String](_Words(), _FailSplit, 4)
          .bind(_Write[String](_Text)))
    h.assert_eq[String](
      "stage 1 / FailSplit / computation failed",
      fail_start.start("bad".array()) as String)
    h.assert_eq[U64](1, fail_start.records())
    h.assert_eq[U64](0, fail_start.completed())
    h.assert_true(fail_start.pause() is _DriverStopped)
    h.assert_false(fail_start.unpause(p0))

    let fail_iter =
      _Driver(
        _Split[String, String](_Words(), _FailSplit, 4)
          .bind(_Write[String](_Text)))
    h.assert_true(fail_iter.start("a!b".array()) is None)
    _Value(h, fail_iter.resume() as Array[ByteSeq] val, "a")
    h.assert_true(fail_iter.written())
    h.assert_eq[String](
      "stage 1 / FailSplit / iterator failed",
      fail_iter.resume() as String)
    h.assert_eq[U64](1, fail_iter.records())
    h.assert_eq[U64](0, fail_iter.completed())
    h.assert_true(fail_iter.pause() is _DriverStopped)

    let spy = _FrameSpy
    let restored = _Driver(spy, 100)
    h.assert_eq[U64](100, restored.records())
    h.assert_eq[U64](100, restored.completed())
    let pr = restored.pause() as _DriverPause
    h.assert_eq[U64](100, pr.position)
    h.assert_true(restored.unpause(pr))
    _Value(h, restored.start("a".array()) as Array[ByteSeq] val, "101")
    h.assert_true(restored.written())
    _Value(h, restored.start("b".array()) as Array[ByteSeq] val, "102")
    h.assert_true(restored.written())
    h.assert_array_eq[U64]([101; 102], spy.frames)
    h.assert_eq[U64](102, restored.completed())

    let max_driver =
      _Driver(_Words().bind(_Write[String](_Text)), U64.max_value())
    h.assert_eq[U64](U64.max_value(), max_driver.records())
    h.assert_eq[U64](U64.max_value(), max_driver.completed())
    let pm = max_driver.pause() as _DriverPause
    h.assert_eq[U64](U64.max_value(), pm.position)
    h.assert_true(max_driver.unpause(pm))
    h.assert_eq[String](
      "input / record count overflow",
      max_driver.start("x".array()) as String)
    h.assert_true(max_driver.blocked())
    h.assert_eq[U64](U64.max_value(), max_driver.records())
    h.assert_eq[U64](U64.max_value(), max_driver.completed())
    h.assert_true(max_driver.pause() is _DriverStopped)
    h.assert_false(max_driver.unpause(pm))
    h.assert_true(max_driver.close() is None)

class \nodoc\ iso _TestCheckpointSpec is pt.UnitTest
  fun name(): String => "checkpoint/spec"

  fun apply(h: pt.TestHelper) ? =>
    let inp = TCPSourceConfig[String].u32_be(_Word, "::1", 0)
    let out = TCPSinkConfig[String](_Text, "::1", 1)

    let golden_app =
      Fitzroy.source[String]("Input", inp)
        .to[String](_Named("Split"), 3)
        .key_by(_Word)
        .to[String, _Counter](
          _Count where max_keys = 5, state_codec = _CounterCodec)
        .to_sink(out)
    let golden = golden_app._checkpoint_spec("A", "1") as _CheckpointSpec
    let hdr: _Bytes = [0x96; 1; 0xc4; 1; 'A'; 0xc4; 1; '1'; 0xc4; 5]
    let framing_stages: _Bytes = [0x92; 0; 4; 0x92]
    let s1_head: _Bytes = [0x94; 1; 1; 0xc4; 5]
    let s1_tail: _Bytes = [3]
    let s2_head: _Bytes = [0x95; 2; 2; 0xc4; 5]
    let s2_mid: _Bytes = [5; 0xc4; 9]
    let expected_desc =
      String.from_array(
        _Join(
          [ hdr; "Input"; framing_stages
            s1_head; "Split"; s1_tail
            s2_head; "Count"; s2_mid; "counter/1" ]))
    h.assert_eq[String](expected_desc, golden.description)
    h.assert_array_eq[USize]([5], golden.limits)

    let framed_golden =
      Fitzroy.source[String](
        "Input", TCPSourceConfig[String].framed(_Fixed(4, 0), "::1", 0))
        .to_sink(out)
        ._checkpoint_spec("A", "1") as _CheckpointSpec
    let framed_tail: _Bytes = [0x92; 1; 4; 0x90]
    let expected_framed =
      String.from_array(_Join([hdr; "Input"; framed_tail]))
    h.assert_eq[String](expected_framed, framed_golden.description)

    let base = _cp_app()
    let spec = base._checkpoint_spec("App", "rev-1") as _CheckpointSpec
    h.assert_array_eq[USize]([5], spec.limits)

    h.assert_eq[String](
      "empty application revision",
      base._checkpoint_spec("App", "") as String)
    h.assert_eq[String](
      "stage 1 / Count / missing state codec",
      _cp_app(where state_codec = None)._checkpoint_spec("App", "1") as String)
    h.assert_eq[String](
      "stage 1 / Count / empty state codec schema",
      _cp_app(where state_codec = _EmptySchemaCodec)
        ._checkpoint_spec("App", "1") as String)
    h.assert_eq[String](
      "stage 1 / Count / max_keys must be positive",
      _cp_app(where max_keys = 0)._checkpoint_spec("App", "1") as String)
    h.assert_eq[String](
      "header size must be 1 to 1048576",
      _cp_app(where header = 0)._checkpoint_spec("App", "1") as String)
    h.assert_eq[String](
      "header size must be 1 to 1048576",
      _cp_app(where header = _Limits.bytes() + 1)
        ._checkpoint_spec("App", "1") as String)
    let bad_split =
      Fitzroy.source[String]("Input", inp)
        .to[String](_PassWord, 0)
        .to_sink(out)
    h.assert_eq[String](
      "stage 1 / Pass / max_outputs must be positive",
      bad_split._checkpoint_spec("App", "1") as String)

    let err_then_split =
      Fitzroy.source[String]("Input", inp)
        .key_by(_Word)
        .to[String, _Counter](_Count, 4)
        .to[String](_PassWord, 2)
        .to_sink(out)
    h.assert_eq[String](
      "stage 1 / Count / missing state codec",
      err_then_split._checkpoint_spec("App", "1") as String)
    let err_then_via =
      Fitzroy.source[String]("Input", inp)
        .key_by(_Word)
        .to[String, _Counter](_Count, 4)
        .key_by(_Word)
        .to[String, _Counter](
          _Count where max_keys = 4, state_codec = _CounterCodec)
        .to_sink(out)
    h.assert_eq[String](
      "stage 1 / Count / missing state codec",
      err_then_via._checkpoint_spec("App", "1") as String)

    let other_net =
      _cp_app(
        where host = "not-an-ip",
        port = 9999,
        destination = "other-host",
        service = 0)
        .with_codec(_Sample[U32]("extra", 0))
    let other_spec =
      other_net._checkpoint_spec("App", "rev-1") as _CheckpointSpec
    h.assert_eq[String](spec.description, other_spec.description)

    let variants: Array[(String, String, Application)] val =
      [ ("App\x00", "rev-1", base)
        ("App", "rev-1\x00", base)
        ("App", "rev-2", base)
        ("App", "rev-1", _cp_app(where source = "Input\x00"))
        ("App", "rev-1", _cp_app(where header = 4))
        ("App", "rev-1", _cp_app(where max_keys = 6))
        ("App", "rev-1", _cp_app(where state_codec = _SecondCodec))
        ("App", "rev-1", _cp_app(where stage_name = "Count\x00"))
        ("App", "rev-1", _cp_app(where schema_nul = true)) ]
    for (aname, rev, app) in variants.values() do
      let other = app._checkpoint_spec(aname, rev) as _CheckpointSpec
      h.assert_ne[String](spec.description, other.description)
    end
    let f4 = _cp_app(where header = 4)._checkpoint_spec("App", "rev-1")
      as _CheckpointSpec
    let f2 = _cp_app(where header = 2)._checkpoint_spec("App", "rev-1")
      as _CheckpointSpec
    h.assert_ne[String](f4.description, f2.description)

    let stateless =
      Fitzroy.source[String]("Input", inp)
        .to[String](_Named("Count"), 5)
        .to_sink(out)
    let s_spec = stateless._checkpoint_spec("App", "rev-1") as _CheckpointSpec
    h.assert_eq[USize](0, s_spec.limits.size())
    h.assert_ne[String](spec.description, s_spec.description)

    let s_name =
      Fitzroy.source[String]("Input", inp)
        .to[String](_Named("Count\x00"), 5)
        .to_sink(out)
        ._checkpoint_spec("App", "rev-1") as _CheckpointSpec
    let s_limit =
      Fitzroy.source[String]("Input", inp)
        .to[String](_Named("Count"), 6)
        .to_sink(out)
        ._checkpoint_spec("App", "rev-1") as _CheckpointSpec
    h.assert_ne[String](s_spec.description, s_name.description)
    h.assert_ne[String](s_spec.description, s_limit.description)

    let ks =
      Fitzroy.source[String]("Input", inp)
        .key_by(_Word)
        .to[String, _Counter](
          _Count where max_keys = 3, state_codec = _CounterCodec)
        .to[String](_Named("Count"), 4)
        .to_sink(out)
    let sk =
      Fitzroy.source[String]("Input", inp)
        .to[String](_Named("Count"), 4)
        .key_by(_Word)
        .to[String, _Counter](
          _Count where max_keys = 3, state_codec = _CounterCodec)
        .to_sink(out)
    let ks_spec = ks._checkpoint_spec("App", "1") as _CheckpointSpec
    let sk_spec = sk._checkpoint_spec("App", "1") as _CheckpointSpec
    h.assert_array_eq[USize]([3], ks_spec.limits)
    h.assert_array_eq[USize]([3], sk_spec.limits)
    h.assert_ne[String](ks_spec.description, sk_spec.description)

    let small = base._checkpoint_spec("A", "1") as _CheckpointSpec
    // The one-byte revision uses bin8. A large revision uses bin32.
    let fill_len = (_Limits.description() - small.description.size()) - 2
    let fill: String val = "r".repeat_str(fill_len)
    let full = base._checkpoint_spec("A", fill) as _CheckpointSpec
    h.assert_eq[USize](_Limits.description(), full.description.size())
    h.assert_eq[String](
      "checkpoint description too large",
      base._checkpoint_spec("A", fill + "r") as String)

  fun _cp_app(
    source: String = "Input",
    host: String = "::1",
    port: U16 = 0,
    destination: String = "::1",
    service: U16 = 1,
    header: (USize | None) = None,
    max_keys: USize = 5,
    state_codec: (StateCodec[_Counter] | None) = _CounterCodec,
    stage_name: String = "Count",
    schema_nul: Bool = false)
    : Application
  =>
    let input =
      match header
      | let size: USize =>
        TCPSourceConfig[String].framed(_Fixed(size, 0), host, port)
      else
        TCPSourceConfig[String].u32_be(_Word, host, port)
      end
    let output = TCPSinkConfig[String](_Text, destination, service)
    let codec: (StateCodec[_Counter] | None) =
      if schema_nul then _NulSchemaCodec else state_codec end
    Fitzroy.source[String](source, input)
      .key_by(_Word)
      .to(
        _NamedCount(stage_name)
        where max_keys = max_keys,
        state_codec = codec)
      .to_sink(output)

class \nodoc\ iso _TestCheckpointCallbacks is pt.UnitTest
  fun name(): String => "checkpoint/callbacks"

  fun apply(h: pt.TestHelper) ? =>
    h.long_test(time.Nanos.from_seconds(5))
    let spy = _CheckpointCallSpy(h)
    let framing = _CountedFraming(spy)
    let input = TCPSourceConfig[String].framed(framing, "::1", 0)
    let output = TCPSinkConfig[String](_Text, "::1", 1)
    let app =
      Fitzroy.source[String]("Input", input)
        .to[String](_CountedStateless(spy), 2)
        .key_by(_Word)
        .to(
          _CountedKeyed(spy)
          where max_keys = 4,
          state_codec = _CountedStateCodec(spy))
        .to_sink(output)

    let job = app._job("App", "1") as _Job
    let routes = job.routes
    let i = routes.preferred()
    let sender = routes.sender(i)?
    let receiver = _Driver(routes.receiver(i)?)
    h.assert_eq[String]("1", _RunFrame(sender, "a".array(), receiver)?)
    spy.expect(
      where headers = 1,
      stateless_calls = 1,
      keyed_calls = 1,
      inits = 1,
      schemas = 0,
      encodes = 0,
      decodes = 0,
      finish = false)

    let spec = app._checkpoint_spec("App", "1") as _CheckpointSpec
    spy.expect(
      where headers = 2,
      stateless_calls = 2,
      keyed_calls = 2,
      inits = 1,
      schemas = 1,
      encodes = 0,
      decodes = 0,
      finish = false)

    let driver: _Driver = spec.bind()
    _Drain(h, driver, "alpha", ["1"])?
    _Drain(h, driver, "beta", ["1"])?
    let out = _CaptureImage
    let snap = _Checkpoint.snapshot(driver, out) as _Snapshot
    h.assert_eq[U64](2, snap.position())
    h.assert_true(snap.step() is _StepDone)
    let rest = _Checkpoint.restore(spec, _ReadImage(out.data())) as _Restore
    let restored: _Driver iso = rest.step() as _Driver iso^
    _RestoredRunner(h, spy).run(consume restored)

class \nodoc\ iso _TestCheckpointRoundtrip is pt.UnitTest
  fun name(): String => "checkpoint/roundtrip"

  fun apply(h: pt.TestHelper) ? =>
    _replay_100_to_101(h)?
    _stage_boundary_yield(h)?
    _byte_budget_accounting(h)?
    _same_named_stages(h)?
    _mixed_empty_and_empty_codec(h)?
    _repeated_snapshots(h)?
    _zero_stages_and_pos_zero(h)?
    _max_entry_progress(h)?
    _property_suffix(h)?

  fun _replay_100_to_101(h: pt.TestHelper) ? =>
    let inp = TCPSourceConfig[String].u32_be(_Word, "::1", 0)
    let out = TCPSinkConfig[String](_Text, "::1", 1)
    let app =
      Fitzroy.source[String]("Input", inp)
        .to[String](_SplitWords, 8)
        .key_by(_Word)
        .to(_WordTag where max_keys = 32, state_codec = _CounterCodec)
        .to_sink(out)
    let spec = app._checkpoint_spec("WordCount", "v1") as _CheckpointSpec
    let orig: _Driver = spec.bind()

    let vocab: Array[String] val =
      [""; "alpha"; "beta alpha"; "a\x00b"; "gamma beta"; ""]
    var i: USize = 0
    while i < 100 do
      let frame = vocab(i % vocab.size())?
      _CollectOutputs(h, orig, frame)?
      i = i + 1
    end
    h.assert_eq[U64](100, orig.records())
    h.assert_eq[U64](100, orig.completed())

    let captured = _CaptureImage
    let snap = _Checkpoint.snapshot(orig, captured, 1, 1) as _Snapshot
    h.assert_eq[U64](100, snap.position())
    let snap_steps = _FinishSnap(h, snap)?
    h.assert_true(snap_steps > 1)
    h.assert_true(orig.idle())

    let suffix: Array[String] val =
      [ "alpha"; ""; "beta a\x00b"; "delta"; "gamma"
        "alpha beta"; ""; "delta"; "a\x00b"; "omega" ]
    let expected = Array[Array[String] val]
    for frame in suffix.values() do
      expected.push(_CollectOutputs(h, orig, frame)?)
    end
    h.assert_eq[U64](110, orig.records())
    h.assert_eq[U64](110, orig.completed())

    let image = captured.data()
    for width in [as USize: 1; 7; 31].values() do
      let reader_in = _ReadImage(image, width)
      let rest = _Checkpoint.restore(spec, reader_in, 1, 1) as _Restore
      (let restored_iso, let rest_steps) = _FinishRestore(h, rest)?
      let restored: _Driver = consume restored_iso
      h.assert_true(rest_steps > 1)
      h.assert_eq[U64](100, restored.records())
      h.assert_eq[U64](100, restored.completed())
      var j: USize = 0
      while j < suffix.size() do
        let actual = _CollectOutputs(h, restored, suffix(j)?)?
        h.assert_array_eq[String](expected(j)?, actual)
        j = j + 1
      end
      h.assert_eq[U64](110, restored.records())
      h.assert_eq[U64](110, restored.completed())
    end

  fun _stage_boundary_yield(h: pt.TestHelper) ? =>
    let inp = TCPSourceConfig[String].u32_be(_Word, "::1", 0)
    let out = TCPSinkConfig[String](_Text, "::1", 1)
    let app =
      Fitzroy.source[String]("Input", inp)
        .key_by(_Word)
        .to(_FirstTag where max_keys = 4, state_codec = _CounterCodec)
        .key_by(_BucketKey)
        .to(_SecondTag where max_keys = 4, state_codec = _SecondCodec)
        .to_sink(out)
    let spec = app._checkpoint_spec("Two", "1") as _CheckpointSpec
    let driver: _Driver = spec.bind()
    _Drain(h, driver, "a", ["2:1:a=1=1"])?
    h.assert_eq[USize](1, driver._slot_size(0)?)
    h.assert_eq[USize](1, driver._slot_size(1)?)

    let captured = _CaptureImage
    let snap = _Checkpoint.snapshot(driver, captured, 1, 262_144) as _Snapshot
    h.assert_eq[USize](1, captured.writes)
    h.assert_true(snap.step() is _StepProgress)
    // Header, first section, and first entry take 3 writes.
    h.assert_eq[USize](3, captured.writes)
    h.assert_true(snap.step() is _StepDone)
    // Second section, second entry, and digest add 3 writes.
    h.assert_eq[USize](6, captured.writes)

    let img_in = _ReadImage(captured.data())
    let rest = _Checkpoint.restore(spec, img_in, 1, 262_144) as _Restore
    let after_header = img_in.reads
    h.assert_true(rest.step() is _StepProgress)
    let after_first = img_in.reads
    // First section reads: count, lengths, key, and value (4 reads).
    h.assert_eq[USize](after_header + 4, after_first)
    let restored: _Driver = rest.step() as _Driver iso^
    h.assert_true(img_in.reads > after_first)
    h.assert_eq[USize](1, restored._slot_size(0)?)
    h.assert_eq[USize](1, restored._slot_size(1)?)
    // Stage 1 produces "1:b=1" -> bucket key "1" hits Stage 2's restored key.
    _Drain(h, restored, "b", ["2:1:b=1=2"])?

  fun _byte_budget_accounting(h: pt.TestHelper) ? =>
    let inp = TCPSourceConfig[String].u32_be(_Word, "::1", 0)
    let out = TCPSinkConfig[String](_Text, "::1", 1)
    // Each entry: 8-byte header + 2-byte key + 8-byte (2x4-byte chunk) value
    // = 18 framed bytes. Section header adds 8 bytes.
    let app =
      Fitzroy.source[String]("Input", inp)
        .key_by(_Word)
        .to(_WordTag where max_keys = 8, state_codec = _SplitChunkCodec)
        .to_sink(out)
    let spec = app._checkpoint_spec("ByteBudget", "1") as _CheckpointSpec
    let driver: _Driver = spec.bind()
    _Drain(h, driver, "aa", ["aa=1"])?
    _Drain(h, driver, "bb", ["bb=1"])?
    _Drain(h, driver, "cc", ["cc=1"])?

    // With max_bytes = 35: step 1 writes section(8) + entry1(18) + entry2(18)
    // and yields; step 2 writes entry3(18) and finishes.
    let cap2 = _CaptureImage
    let snap2 = _Checkpoint.snapshot(driver, cap2, 64, 35) as _Snapshot
    h.assert_eq[USize](2, _FinishSnap(h, snap2)?)
    let rest2 = _Checkpoint.restore(spec, _ReadImage(cap2.data()), 64, 35)
      as _Restore
    (_, let rsteps2) = _FinishRestore(h, rest2)?
    h.assert_eq[USize](2, rsteps2)

    // With max_bytes = 17, 18-byte entries take 3 steps (8+18, 18, 18).
    // Counting only the 10-byte header and key would finish in 2 steps.
    let cap3 = _CaptureImage
    let snap3 = _Checkpoint.snapshot(driver, cap3, 64, 17) as _Snapshot
    h.assert_eq[USize](3, _FinishSnap(h, snap3)?)
    let rest3 = _Checkpoint.restore(spec, _ReadImage(cap3.data()), 64, 17)
      as _Restore
    (_, let rsteps3) = _FinishRestore(h, rest3)?
    h.assert_eq[USize](3, rsteps3)

    // With max_bytes = 8, step() yields after each 8-byte section header.
    let empty3_app =
      Fitzroy.source[String]("Input", inp)
        .key_by(_Word)
        .to[String, _Counter](
          _Count where max_keys = 2, state_codec = _CounterCodec)
        .key_by(_Word)
        .to[String, _Counter](
          _Count where max_keys = 2, state_codec = _CounterCodec)
        .key_by(_Word)
        .to[String, _Counter](
          _Count where max_keys = 2, state_codec = _CounterCodec)
        .to_sink(out)
    let e3_spec = empty3_app._checkpoint_spec("Empty3", "1") as _CheckpointSpec
    let e3_driver: _Driver = e3_spec.bind()
    let e3_cap = _CaptureImage
    let e3_snap = _Checkpoint.snapshot(e3_driver, e3_cap, 64, 8) as _Snapshot
    h.assert_eq[USize](3, _FinishSnap(h, e3_snap)?)
    let e3_rest =
      _Checkpoint.restore(e3_spec, _ReadImage(e3_cap.data()), 64, 8) as _Restore
    (_, let e3_rsteps) = _FinishRestore(h, e3_rest)?
    h.assert_eq[USize](3, e3_rsteps)

  fun _same_named_stages(h: pt.TestHelper) ? =>
    let inp = TCPSourceConfig[String].u32_be(_Word, "::1", 0)
    let out = TCPSinkConfig[String](_Text, "::1", 1)
    let app =
      Fitzroy.source[String]("Input", inp)
        .key_by(_Word)
        .to(
          _NamedCount("Count")
          where max_keys = 5,
          state_codec = _CounterCodec)
        .to[String](_Repeat, 2)
        .key_by(_Word)
        .to(
          _NamedCount("Count")
          where max_keys = 4,
          state_codec = _SecondCodec)
        .to_sink(out)
    let spec = app._checkpoint_spec("SameName", "1") as _CheckpointSpec
    h.assert_array_eq[USize]([5; 4], spec.limits)
    let orig: _Driver = spec.bind()
    _Drain(h, orig, "a", ["1"; "2"])?
    _Drain(h, orig, "a", ["1"; "2"])?
    _Drain(h, orig, "b", ["3"; "4"])?
    let captured = _CaptureImage
    let snap = _Checkpoint.snapshot(orig, captured, 1, 262_144) as _Snapshot
    _FinishSnap(h, snap)?
    let rest = _Checkpoint.restore(spec, _ReadImage(captured.data(), 5), 1, 1)
      as _Restore
    (let restored_iso, _) = _FinishRestore(h, rest)?
    let restored: _Driver = consume restored_iso
    h.assert_eq[USize](2, restored._slot_size(0)?)
    h.assert_eq[USize](2, restored._slot_size(1)?)
    for frame in ["a"; "b"; "c"].values() do
      h.assert_array_eq[String](
        _CollectOutputs(h, orig, frame)?,
        _CollectOutputs(h, restored, frame)?)
    end

  fun _mixed_empty_and_empty_codec(h: pt.TestHelper) ? =>
    let inp = TCPSourceConfig[String].u32_be(_Word, "::1", 0)
    let out = TCPSinkConfig[String](_Text, "::1", 1)
    let app =
      Fitzroy.source[String]("Input", inp)
        .key_by(_Word)
        .to[String, _Counter](
          _Count where max_keys = 4, state_codec = _CounterCodec)
        .key_by(_Word)
        .to[String, _Counter](
          _Count where max_keys = 4, state_codec = _SecondCodec)
        .to_sink(out)
    let spec = app._checkpoint_spec("Mixed", "1") as _CheckpointSpec

    let img_a = _CaptureImage
    let d_a: _Driver = spec._bind_at(1)
    h.assert_true(d_a._load_slot(1, "1", _CounterBytes(9)) is None)
    let snap_a = _Checkpoint.snapshot(d_a, img_a) as _Snapshot
    h.assert_true(snap_a.step() is _StepDone)
    let rest_a = _Checkpoint.restore(spec, _ReadImage(img_a.data())) as _Restore
    let ra: _Driver = rest_a.step() as _Driver iso^
    h.assert_eq[USize](0, ra._slot_size(0)?)
    h.assert_eq[USize](1, ra._slot_size(1)?)
    // Stage 1 counts "x" -> "1"; Stage 2 hits restored key "1" (9 -> 10).
    _Drain(h, ra, "x", ["10"])?

    let img_b = _CaptureImage
    let d_b: _Driver = spec._bind_at(1)
    h.assert_true(d_b._load_slot(0, "k", _CounterBytes(4)) is None)
    let snap_b = _Checkpoint.snapshot(d_b, img_b) as _Snapshot
    h.assert_true(snap_b.step() is _StepDone)
    let rest_b = _Checkpoint.restore(spec, _ReadImage(img_b.data())) as _Restore
    let rb: _Driver = rest_b.step() as _Driver iso^
    h.assert_eq[USize](1, rb._slot_size(0)?)
    h.assert_eq[USize](0, rb._slot_size(1)?)
    // Stage 1 hits restored key "k" (4 -> 5); Stage 2 creates key "5" -> "1".
    _Drain(h, rb, "k", ["1"])?
    _Drain(h, rb, "k", ["1"])?
    h.assert_eq[USize](2, rb._slot_size(1)?)

    let empty_app =
      Fitzroy.source[String]("Input", inp)
        .key_by(_Word)
        .to[String, _Counter](
          _Count where max_keys = 4, state_codec = _EmptyCodec)
        .to_sink(out)
    let espec = empty_app._checkpoint_spec("EmptyVal", "1") as _CheckpointSpec
    let ed: _Driver = espec.bind()
    _Drain(h, ed, "", ["1"])?
    _Drain(h, ed, "a", ["1"])?
    _Drain(h, ed, "b", ["1"])?
    let ecap = _CaptureImage
    // Each section header and entry counts 8 header bytes toward max_bytes,
    // so 1 section + 3 empty-value entries take 4 steps at max_bytes = 8.
    let esnap = _Checkpoint.snapshot(ed, ecap, 64, 8) as _Snapshot
    h.assert_eq[USize](4, _FinishSnap(h, esnap)?)
    let erest = _Checkpoint.restore(espec, _ReadImage(ecap.data()), 64, 8)
      as _Restore
    (let er_iso, let er_steps) = _FinishRestore(h, erest)?
    let er_driver: _Driver = consume er_iso
    h.assert_eq[USize](4, er_steps)
    h.assert_eq[USize](3, er_driver._slot_size(0)?)
    // _EmptyCodec.decode sets value = 5, so next increment returns "6".
    _Drain(h, er_driver, "a", ["6"])?

  fun _repeated_snapshots(h: pt.TestHelper) ? =>
    let inp = TCPSourceConfig[String].u32_be(_Word, "::1", 0)
    let out = TCPSinkConfig[String](_Text, "::1", 1)
    let app =
      Fitzroy.source[String]("Input", inp)
        .key_by(_Word)
        .to(_WordTag where max_keys = 8, state_codec = _CounterCodec)
        .to_sink(out)
    let spec = app._checkpoint_spec("Repeat", "1") as _CheckpointSpec
    let driver: _Driver = spec.bind()
    _Drain(h, driver, "x", ["x=1"])?
    _Drain(h, driver, "x", ["x=2"])?
    _Drain(h, driver, "y", ["y=1"])?
    let cap3 = _CaptureImage
    let s3 = _Checkpoint.snapshot(driver, cap3) as _Snapshot
    h.assert_eq[U64](3, s3.position())
    h.assert_true(s3.step() is _StepDone)
    _Drain(h, driver, "x", ["x=3"])?
    _Drain(h, driver, "y", ["y=2"])?
    _Drain(h, driver, "z", ["z=1"])?
    let cap6 = _CaptureImage
    let s6 = _Checkpoint.snapshot(driver, cap6) as _Snapshot
    h.assert_eq[U64](6, s6.position())
    h.assert_true(s6.step() is _StepDone)

    let r3 = _Checkpoint.restore(spec, _ReadImage(cap3.data())) as _Restore
    let d3: _Driver = r3.step() as _Driver iso^
    h.assert_eq[U64](3, d3.completed())
    _Drain(h, d3, "x", ["x=3"])?
    _Drain(h, d3, "z", ["z=1"])?

    let r6 = _Checkpoint.restore(spec, _ReadImage(cap6.data())) as _Restore
    let d6: _Driver = r6.step() as _Driver iso^
    h.assert_eq[U64](6, d6.completed())
    _Drain(h, d6, "x", ["x=4"])?
    _Drain(h, d6, "z", ["z=2"])?

  fun _zero_stages_and_pos_zero(h: pt.TestHelper) ? =>
    let inp = TCPSourceConfig[String].u32_be(_Word, "::1", 0)
    let out = TCPSinkConfig[String](_Text, "::1", 1)
    let stateless =
      Fitzroy.source[String]("Input", inp)
        .to[String](_PassWord, 2)
        .to_sink(out)
    let zspec = stateless._checkpoint_spec("Stateless", "1") as _CheckpointSpec
    let zd: _Driver = zspec.bind()
    _Drain(h, zd, "hi", ["hi"])?
    let zcap = _CaptureImage
    let zsnap = _Checkpoint.snapshot(zd, zcap) as _Snapshot
    h.assert_true(zsnap.step() is _StepDone)
    let zrest = _Checkpoint.restore(zspec, _ReadImage(zcap.data())) as _Restore
    let zdr: _Driver = zrest.step() as _Driver iso^
    h.assert_eq[U64](1, zdr.completed())

    let keyed =
      Fitzroy.source[String]("Input", inp)
        .key_by(_Word)
        .to(_WordTag where max_keys = 4, state_codec = _CounterCodec)
        .to_sink(out)
    let kspec = keyed._checkpoint_spec("PosZero", "1") as _CheckpointSpec
    let kd: _Driver = kspec.bind()
    let kcap = _CaptureImage
    let ksnap = _Checkpoint.snapshot(kd, kcap) as _Snapshot
    h.assert_true(ksnap.step() is _StepDone)
    let krest = _Checkpoint.restore(kspec, _ReadImage(kcap.data())) as _Restore
    let kdr: _Driver = krest.step() as _Driver iso^
    h.assert_eq[U64](0, kdr.completed())
    h.assert_eq[USize](0, kdr._slot_size(0)?)

  fun _max_entry_progress(h: pt.TestHelper) ? =>
    let max_k: String val = "k".repeat_str(_Limits.bytes())
    let max_v: _Bytes = recover val Array[U8].init('v', _Limits.bytes()) end
    let inp = TCPSourceConfig[String].u32_be(_Word, "::1", 0)
    let out = TCPSinkConfig[String](_Text, "::1", 1)
    let app =
      Fitzroy.source[String]("Input", inp)
        .key_by(_Word)
        .to[String, _Counter](
          _Count
          where max_keys = 2,
          state_codec = _MaxValueCodec(max_v))
        .to_sink(out)
    let spec = app._checkpoint_spec("MaxEntry", "1") as _CheckpointSpec
    let driver: _Driver = spec.bind()
    _Drain(h, driver, max_k, ["1"])?
    let cap = _CaptureImage
    // With max_bytes = 1, step 1 writes the section header and step 2 writes
    // the 2 MiB entry + digest, guaranteeing forward progress.
    let snap = _Checkpoint.snapshot(driver, cap, 64, 1) as _Snapshot
    h.assert_eq[USize](2, _FinishSnap(h, snap)?)
    let rest = _Checkpoint.restore(spec, _ReadImage(cap.data(), 65_536), 64, 1)
      as _Restore
    (let r_iso, let r_steps) = _FinishRestore(h, rest)?
    let rdriver: _Driver = consume r_iso
    h.assert_eq[USize](2, r_steps)
    h.assert_eq[USize](1, rdriver._slot_size(0)?)
    _Drain(h, rdriver, max_k, ["2"])?

  fun _property_suffix(h: pt.TestHelper) ? =>
    let inp = TCPSourceConfig[String].u32_be(_Word, "::1", 0)
    let out = TCPSinkConfig[String](_Text, "::1", 1)
    let app =
      Fitzroy.source[String]("Input", inp)
        .to[String](_SplitWords, 8)
        .key_by(_Word)
        .to(_WordTag where max_keys = 16, state_codec = _CounterCodec)
        .to_sink(out)
    let spec = app._checkpoint_spec("Prop", "1") as _CheckpointSpec
    let frames: Array[String] val =
      [""; "a"; "b a"; "x\x00y"; "a x\x00y"; "c"; ""; "b"]
    let gen =
      recover
        pt.Generators.zip2[U64, U64](pt.Generators.u64(), pt.Generators.u64())
      end
    h.for_all[(U64, U64)](consume gen)(
      {(pair, check) ? =>
        (let pre_bits, let post_bits) = pair
        let orig: _Driver = spec.bind()
        let split_at = (pre_bits and 15).usize()
        var pre = pre_bits >> 4
        var i: USize = 0
        while i < split_at do
          let f = frames((pre and 7).usize())?
          _CollectOutputs(check, orig, f)?
          pre = pre >> 3
          i = i + 1
        end
        let cap = _CaptureImage
        let max_e = 1 + ((post_bits >> 32).usize() % 3)
        let max_b = 1 + ((post_bits >> 40).usize() % 32)
        let snap = _Checkpoint.snapshot(orig, cap, max_e, max_b) as _Snapshot
        _FinishSnap(check, snap)?
        let width = 1 + ((post_bits >> 48).usize() % 19)
        let rest =
          _Checkpoint.restore(spec, _ReadImage(cap.data(), width), max_e, max_b)
            as _Restore
        (let restored_iso, _) = _FinishRestore(check, rest)?
        let restored: _Driver = consume restored_iso
        check.assert_eq[U64](split_at.u64(), restored.completed())
        var post = post_bits
        var j: USize = 0
        while j < 8 do
          let f = frames((post and 7).usize())?
          let left = _CollectOutputs(check, orig, f)?
          let right = _CollectOutputs(check, restored, f)?
          check.assert_array_eq[String](left, right)
          post = post >> 3
          j = j + 1
        end
      })?

class \nodoc\ iso _TestCheckpointFailures is pt.UnitTest
  fun name(): String => "checkpoint/failures"

  fun apply(h: pt.TestHelper) ? =>
    let inp = TCPSourceConfig[String].u32_be(_Word, "::1", 0)
    let out = TCPSinkConfig[String](_Text, "::1", 1)
    let app =
      Fitzroy.source[String]("Input", inp)
        .key_by(_Word)
        .to(_WordTag where max_keys = 4, state_codec = _CounterCodec)
        .to_sink(out)
    let spec = app._checkpoint_spec("Fail", "v1") as _CheckpointSpec
    let driver: _Driver = spec.bind()
    _Drain(h, driver, "alpha", ["alpha=1"])?
    _Drain(h, driver, "beta", ["beta=1"])?

    _check_pre_validation(h, spec, driver)?

    let clean_out = _CaptureImage
    let clean_snap = _Checkpoint.snapshot(driver, clean_out) as _Snapshot
    h.assert_true(clean_snap.step() is _StepDone)
    let image = clean_out.data()

    _check_snapshot_states_and_errors(h, spec, driver, clean_out.writes)?
    _check_restore_states_and_corruptions(h, spec, image)?

  fun _check_pre_validation(
    h: pt.TestHelper,
    spec: _CheckpointSpec,
    driver: _Driver)
    ?
  =>
    let unused_out = _CaptureImage
    h.assert_eq[String](
      "checkpoint / write / invalid budget",
      _Checkpoint.snapshot(driver, unused_out, 0, 64) as String)
    h.assert_eq[String](
      "checkpoint / write / invalid budget",
      _Checkpoint.snapshot(driver, unused_out, 64, 0) as String)
    let unbound = _Driver(_Words().bind(_Write[String](_Text)))
    h.assert_eq[String](
      "checkpoint / write / missing checkpoint binding",
      _Checkpoint.snapshot(unbound, unused_out) as String)
    h.assert_eq[USize](0, unused_out.writes)
    h.assert_true(driver.idle())

    let unused_in = _ReadImage([])
    h.assert_eq[String](
      "checkpoint / read / invalid budget",
      _Checkpoint.restore(spec, unused_in, 0, 64) as String)
    h.assert_eq[String](
      "checkpoint / read / invalid budget",
      _Checkpoint.restore(spec, unused_in, 64, 0) as String)
    h.assert_eq[USize](0, unused_in.reads)

    let live_bound: _Driver = spec.bind()
    h.assert_eq[String](
      "checkpoint / read / driver sealed",
      live_bound._load_slot(0, "late", _CounterBytes(1)) as String)

    let zero_d: _Driver = spec._bind_at(0)
    h.assert_true(zero_d._load_slot(0, "a", _CounterBytes(1)) is None)
    let zero_out = _CaptureImage
    h.assert_eq[String](
      "checkpoint / write / stage 1 / WordTag / nonempty state at position 0",
      _Checkpoint.snapshot(zero_d, zero_out) as String)
    h.assert_eq[USize](0, zero_out.writes)
    h.assert_true(zero_d.idle())

    let no_codec_slots = Array[_StateSlot]
    let no_codec_head =
      _Via[String, String, _Counter](_Words(), _Word, _Count, 4)
        .bind(_Write[String](_Text) where slots = no_codec_slots)
    let no_codec_d =
      _Driver(no_codec_head, 1, _CheckpointBinding(spec, no_codec_slots))
    let no_codec_out = _CaptureImage
    h.assert_eq[String](
      "checkpoint / write / stage 1 / Count / missing state codec",
      _Checkpoint.snapshot(no_codec_d, no_codec_out) as String)
    h.assert_eq[USize](0, no_codec_out.writes)
    h.assert_true(no_codec_d.idle())

    let busy_d: _Driver = spec._bind_at(0)
    busy_d.start("x".array())
    h.assert_true(_Checkpoint.snapshot(busy_d, unused_out) is _DriverBusy)
    h.assert_eq[String](
      "checkpoint / read / driver sealed",
      busy_d._load_slot(0, "late", _CounterBytes(1)) as String)
    h.assert_true(busy_d.written())
    h.assert_true(busy_d.idle())
    h.assert_eq[String](
      "checkpoint / read / driver sealed",
      busy_d._load_slot(0, "late", _CounterBytes(1)) as String)
    h.assert_eq[USize](0, unused_out.writes)

    let paused_tok = driver.pause() as _DriverPause
    h.assert_eq[String](
      "checkpoint / write / driver already paused",
      _Checkpoint.snapshot(driver, unused_out) as String)
    h.assert_eq[String](
      "checkpoint / read / driver sealed",
      driver._load_slot(0, "late", _CounterBytes(1)) as String)
    h.assert_true(driver.unpause(paused_tok))

    let stopped_d: _Driver = spec._bind_at(0)
    stopped_d.close()
    h.assert_eq[String](
      "checkpoint / write / driver stopped",
      _Checkpoint.snapshot(stopped_d, unused_out) as String)
    h.assert_eq[String](
      "checkpoint / read / driver sealed",
      stopped_d._load_slot(0, "late", _CounterBytes(1)) as String)
    h.assert_eq[USize](0, unused_out.writes)

    let paused_fresh: _Driver = spec._bind_at(0)
    let pf_tok = paused_fresh.pause() as _DriverPause
    h.assert_eq[String](
      "checkpoint / read / driver sealed",
      paused_fresh._load_slot(0, "late", _CounterBytes(1)) as String)
    h.assert_true(paused_fresh.unpause(pf_tok))
    h.assert_eq[String](
      "checkpoint / read / driver sealed",
      paused_fresh._load_slot(0, "late", _CounterBytes(1)) as String)

  fun _check_snapshot_states_and_errors(
    h: pt.TestHelper,
    spec: _CheckpointSpec,
    driver: _Driver,
    total_writes: USize)
    ?
  =>
    let fail_hdr = _CaptureImage(1)
    h.assert_eq[String](
      "checkpoint / write / IO failed",
      _Checkpoint.snapshot(driver, fail_hdr) as String)
    h.assert_true(driver.idle())

    var w: USize = 2
    while w <= total_writes do
      let bad_out = _CaptureImage(w)
      let snap = _Checkpoint.snapshot(driver, bad_out, 1, 262_144) as _Snapshot
      var failed: (String | None) = None
      while true do
        match \exhaustive\ snap.step()
        | _StepProgress => None
        | _StepDone =>
          h.fail("unexpected success on write " + w.string())
          break
        | let reason: String => failed = reason; break
        end
      end
      h.assert_eq[String]("checkpoint / write / IO failed", failed as String)
      h.assert_true(driver.idle())
      h.assert_eq[String](
        "checkpoint / write / IO failed", snap.step() as String)
      w = w + 1
    end

    let done_snap = _Checkpoint.snapshot(driver, _CaptureImage) as _Snapshot
    h.assert_true(done_snap.step() is _StepDone)
    h.assert_eq[String](
      "checkpoint / write / snapshot already finished",
      done_snap.step() as String)
    let active2 = _Checkpoint.snapshot(driver, _CaptureImage, 1, 1) as _Snapshot
    done_snap.abort()
    h.assert_true(driver.paused())
    h.assert_true(active2.step() is _StepProgress)
    active2.abort()
    h.assert_true(driver.idle())
    h.assert_eq[String](
      "checkpoint / write / snapshot aborted",
      active2.step() as String)

    let failed_out = _CaptureImage(2)
    let failed_snap = _Checkpoint.snapshot(driver, failed_out) as _Snapshot
    h.assert_eq[String](
      "checkpoint / write / IO failed", failed_snap.step() as String)
    let active3 = _Checkpoint.snapshot(driver, _CaptureImage) as _Snapshot
    failed_snap.abort()
    active2.abort()
    h.assert_true(driver.paused())
    h.assert_true(active3.step() is _StepDone)
    h.assert_true(driver.idle())

    let close_d: _Driver = spec.bind()
    _Drain(h, close_d, "a", ["a=1"])?
    let close_out = _CaptureImage
    let close_snap = _Checkpoint.snapshot(close_d, close_out, 1, 1) as _Snapshot
    h.assert_true(close_snap.step() is _StepProgress)
    let before_close_writes = close_out.writes
    h.assert_eq[String]("checkpoint / incomplete", close_d.close() as String)
    h.assert_eq[String](
      "checkpoint / write / driver not paused", close_snap.step() as String)
    h.assert_eq[USize](before_close_writes, close_out.writes)

    let inp = TCPSourceConfig[String].u32_be(_Word, "::1", 0)
    let out = TCPSinkConfig[String](_Text, "::1", 1)

    let enc_app =
      Fitzroy.source[String]("Input", inp)
        .key_by(_Word)
        .to(_WordTag where max_keys = 4, state_codec = _FailEncodeCodec)
        .to_sink(out)
    let enc_spec = enc_app._checkpoint_spec("EncFail", "1") as _CheckpointSpec
    let ed: _Driver = enc_spec.bind()
    _Drain(h, ed, "SECRET-KEY-XYZ", ["SECRET-KEY-XYZ=1"])?
    let esnap = _Checkpoint.snapshot(ed, _CaptureImage) as _Snapshot
    let enc_err = esnap.step() as String
    h.assert_eq[String](
      "checkpoint / write / stage 1 / WordTag / state encode failed", enc_err)
    h.assert_false(enc_err.contains("SECRET-KEY-XYZ"))
    h.assert_eq[String](enc_err, esnap.step() as String)
    h.assert_true(ed.idle())

    let many_bufs: Array[ByteSeq] val =
      recover val Array[ByteSeq].init("", 65) end
    let buf_app =
      Fitzroy.source[String]("Input", inp)
        .key_by(_Word)
        .to[String, _Counter](
          _Count where max_keys = 2, state_codec = _FixedChunks(many_bufs))
        .to_sink(out)
    let buf_d: _Driver =
      (buf_app._checkpoint_spec("TooManyBufs", "1") as _CheckpointSpec).bind()
    _Drain(h, buf_d, "a", ["1"])?
    let buf_snap = _Checkpoint.snapshot(buf_d, _CaptureImage) as _Snapshot
    h.assert_eq[String](
      "checkpoint / write / stage 1 / Count / too many state buffers",
      buf_snap.step() as String)
    h.assert_true(buf_d.idle())

    let over_val: _Bytes =
      recover val Array[U8].init('v', _Limits.bytes() + 1) end
    let val_app =
      Fitzroy.source[String]("Input", inp)
        .key_by(_Word)
        .to[String, _Counter](
          _Count where max_keys = 2, state_codec = _FixedChunks([over_val]))
        .to_sink(out)
    let val_d: _Driver =
      (val_app._checkpoint_spec("TooLargeVal", "1") as _CheckpointSpec).bind()
    _Drain(h, val_d, "a", ["1"])?
    let val_snap = _Checkpoint.snapshot(val_d, _CaptureImage) as _Snapshot
    h.assert_eq[String](
      "checkpoint / write / stage 1 / Count / state value too large",
      val_snap.step() as String)
    h.assert_true(val_d.idle())

    let pre_slots = Array[_StateSlot]
    let pre_head =
      _Via[String, String, _Counter](
        _Words(), _Word, _WordTag, 4, _CounterCodec)
        .bind(_Write[String](_Text) where slots = pre_slots)
    let pre_driver = _Driver(pre_head, 0, _CheckpointBinding(spec, pre_slots))
    _Drain(h, pre_driver, "k1", ["k1=1"])?
    let pre_snap = _Checkpoint.snapshot(pre_driver, _CaptureImage) as _Snapshot
    // Bypass _Driver to mutate existing key "k1" in place before step 1.
    pre_head("k1".array(), 2)
    h.assert_eq[String](
      "checkpoint / write / stage 1 / WordTag / state modified during snapshot",
      pre_snap.step() as String)
    h.assert_true(pre_driver.idle())

    let two_app =
      Fitzroy.source[String]("Input", inp)
        .key_by(_Word)
        .to(_FirstTag where max_keys = 4, state_codec = _CounterCodec)
        .key_by(_BucketKey)
        .to(_SecondTag where max_keys = 4, state_codec = _SecondCodec)
        .to_sink(out)
    let two_spec = two_app._checkpoint_spec("TwoMut", "1") as _CheckpointSpec
    let two_slots = Array[_StateSlot]
    let s1_path =
      _Via[String, String, _Counter](
        _Words(), _Word, _FirstTag, 4, _CounterCodec)
    let two_head =
      _Via[String, String, _Counter](
        s1_path, _BucketKey, _SecondTag, 4, _SecondCodec)
        .bind(_Write[String](_Text) where slots = two_slots)
    let two_driver =
      _Driver(two_head, 0, _CheckpointBinding(two_spec, two_slots))
    _Drain(h, two_driver, "k1", ["2:1:k1=1=1"])?
    let two_snap =
      _Checkpoint.snapshot(two_driver, _CaptureImage, 1, 262_144) as _Snapshot
    h.assert_true(two_snap.step() is _StepProgress)
    // Bypass _Driver to mutate stage 2 before step 2 opens stage 2's section.
    two_head("k2".array(), 2)
    h.assert_eq[String](
      "checkpoint / write / stage 2 / Second / state modified during snapshot",
      two_snap.step() as String)
    h.assert_true(two_driver.idle())

    // Mutating stage 1 alone after stage 1 finishes stepping causes step()
    // to fail before finish() writes the digest.
    let split_app =
      Fitzroy.source[String]("Input", inp)
        .key_by(_Word)
        .to(_FirstTag where max_keys = 4, state_codec = _CounterCodec)
        .to[String](_Skip, 2)
        .key_by(_Word)
        .to(_SecondTag where max_keys = 4, state_codec = _SecondCodec)
        .to_sink(out)
    let split_spec =
      split_app._checkpoint_spec("LateS1Mut", "1") as _CheckpointSpec
    let split_slots = Array[_StateSlot]
    let m1 =
      _Via[String, String, _Counter](
        _Words(), _Word, _FirstTag, 4, _CounterCodec)
    let m2 = _Split[String, String](m1, _Skip, 2)
    let split_head =
      _Via[String, String, _Counter](
        m2, _Word, _SecondTag, 4, _SecondCodec)
        .bind(_Write[String](_Text) where slots = split_slots)
    let split_driver =
      _Driver(split_head, 1, _CheckpointBinding(split_spec, split_slots))
    h.assert_true(split_driver._load_slot(0, "k1", _CounterBytes(1)) is None)
    h.assert_true(split_driver._load_slot(1, "s2", _CounterBytes(1)) is None)
    let split_snap =
      _Checkpoint.snapshot(split_driver, _CaptureImage, 1, 262_144)
        as _Snapshot
    h.assert_true(split_snap.step() is _StepProgress)
    // Bypass _Driver: updates stage 1 only because _Skip drops the output.
    split_head("k1".array(), 2)
    h.assert_eq[String](
      "checkpoint / write / stage 1 / First / state modified during snapshot",
      split_snap.step() as String)
    h.assert_true(split_driver.idle())

  fun _check_restore_states_and_corruptions(
    h: pt.TestHelper,
    spec: _CheckpointSpec,
    image: _Bytes)
    ?
  =>
    let rest = _Checkpoint.restore(spec, _ReadImage(image), 1, 262_144)
      as _Restore
    h.assert_true(rest.step() is _StepProgress)
    let restored: _Driver = rest.step() as _Driver iso^
    h.assert_eq[U64](2, restored.completed())
    h.assert_eq[String](
      "checkpoint / read / driver sealed",
      restored._load_slot(0, "late", _CounterBytes(1)) as String)
    rest.abort()
    h.assert_eq[String](
      "checkpoint / read / restore already finished", rest.step() as String)

    let pre_aborted = _Checkpoint.restore(spec, _ReadImage(image), 1, 262_144)
      as _Restore
    pre_aborted.abort()
    pre_aborted.abort()
    h.assert_eq[String](
      "checkpoint / read / restore aborted", pre_aborted.step() as String)

    let aborted = _Checkpoint.restore(spec, _ReadImage(image), 1, 262_144)
      as _Restore
    h.assert_true(aborted.step() is _StepProgress)
    aborted.abort()
    aborted.abort()
    h.assert_eq[String](
      "checkpoint / read / restore aborted", aborted.step() as String)

    var cut: USize = 0
    while cut < image.size() do
      let trunc = _ReadImage(image.trim(0, cut))
      h.assert_eq[String](
        "checkpoint / read / invalid checkpoint image",
        _run_restore(spec, trunc) as String)
      cut = cut + 1
    end

    var off: USize = 0
    while off <= image.size() do
      h.assert_eq[String](
        "checkpoint / read / IO failed",
        _run_restore(spec, _ReadImage(image, 1, off)) as String)
      off = off + 1
    end

    let no_eof = _ReadImage(image)
    no_eof.eof = files.FileOK
    h.assert_eq[String](
      "checkpoint / read / IO failed",
      _run_restore(spec, no_eof) as String)
    let trailing = _ReadImage(_Join([image; "!"]))
    h.assert_eq[String](
      "checkpoint / read / invalid checkpoint image",
      _run_restore(spec, trailing) as String)

    // Flip magic, version, description length, position, section count,
    // entry key, entry value, and digest -> invalid checkpoint image.
    let pos_off = _Image.magic().size() + 4 + spec.description.size()
    let sec_off = pos_off + _Image.section_header_size()
    let body_len = image.size() - 32
    let invalid_offsets: Array[USize] val =
      [ 0; 4; 5; pos_off; sec_off; sec_off + 16; body_len - 1
        image.size() - 1 ]
    for pos in invalid_offsets.values() do
      let bad = image.clone()
      bad(pos)? = bad(pos)? xor 0xFF
      h.assert_eq[String](
        "checkpoint / read / invalid checkpoint image",
        _run_restore(spec, _ReadImage(consume bad)) as String)
    end
    // Flip a description byte -> incompatible checkpoint description.
    let bad_desc = image.clone()
    bad_desc(9)? = bad_desc(9)? xor 0xFF
    h.assert_eq[String](
      "checkpoint / read / incompatible checkpoint description",
      _run_restore(spec, _ReadImage(consume bad_desc)) as String)

    let inp = TCPSourceConfig[String].u32_be(_Word, "::1", 0)
    let out = TCPSinkConfig[String](_Text, "::1", 1)
    let other_rev =
      Fitzroy.source[String]("Input", inp)
        .key_by(_Word)
        .to(_WordTag where max_keys = 4, state_codec = _CounterCodec)
        .to_sink(out)
        ._checkpoint_spec("Fail", "v2") as _CheckpointSpec
    h.assert_eq[String](
      "checkpoint / read / incompatible checkpoint description",
      _run_restore(other_rev, _ReadImage(image)) as String)
    let other_stage =
      Fitzroy.source[String]("Input", inp)
        .key_by(_Word)
        .to(
          _NamedCount("Other")
          where max_keys = 4,
          state_codec = _CounterCodec)
        .to_sink(out)
        ._checkpoint_spec("Fail", "v1") as _CheckpointSpec
    h.assert_eq[String](
      "checkpoint / read / incompatible checkpoint description",
      _run_restore(other_stage, _ReadImage(image)) as String)
    let other_schema =
      Fitzroy.source[String]("Input", inp)
        .key_by(_Word)
        .to(_WordTag where max_keys = 4, state_codec = _SecondCodec)
        .to_sink(out)
        ._checkpoint_spec("Fail", "v1") as _CheckpointSpec
    h.assert_eq[String](
      "checkpoint / read / incompatible checkpoint description",
      _run_restore(other_schema, _ReadImage(image)) as String)
    let other_framing =
      Fitzroy.source[String](
        "Input", TCPSourceConfig[String].framed(_Fixed(4, 0), "::1", 0))
        .key_by(_Word)
        .to(_WordTag where max_keys = 4, state_codec = _CounterCodec)
        .to_sink(out)
        ._checkpoint_spec("Fail", "v1") as _CheckpointSpec
    h.assert_eq[String](
      "checkpoint / read / incompatible checkpoint description",
      _run_restore(other_framing, _ReadImage(image)) as String)

    let over_count = _forge_image(spec.description, 2, 5, [])?
    h.assert_eq[String](
      "checkpoint / read / invalid checkpoint image",
      _run_restore(spec, _ReadImage(over_count)) as String)
    let pos0_nonempty =
      _forge_image(spec.description, 0, 1, [("k", _CounterBytes(1))])?
    h.assert_eq[String](
      "checkpoint / read / invalid checkpoint image",
      _run_restore(spec, _ReadImage(pos0_nonempty)) as String)
    let dup =
      _forge_image(
        spec.description,
        2,
        2,
        [ ("SECRET-KEY-XYZ", _CounterBytes(1))
          ("SECRET-KEY-XYZ", _CounterBytes(2)) ])?
    let dup_rest = _Checkpoint.restore(spec, _ReadImage(dup)) as _Restore
    let dup_err = dup_rest.step() as String
    h.assert_eq[String](
      "checkpoint / read / stage 1 / WordTag / duplicate key", dup_err)
    h.assert_false(dup_err.contains("SECRET-KEY-XYZ"))
    dup_rest.abort()
    h.assert_eq[String](dup_err, dup_rest.step() as String)
    let bad_val =
      _forge_image(
        spec.description,
        2,
        1,
        [("SECRET-KEY-XYZ", "SECRET-VAL-987".array())])?
    let dec_rest = _Checkpoint.restore(spec, _ReadImage(bad_val)) as _Restore
    let dec_err = dec_rest.step() as String
    h.assert_eq[String](
      "checkpoint / read / stage 1 / WordTag / state decode failed", dec_err)
    h.assert_false(dec_err.contains("SECRET-KEY-XYZ"))
    h.assert_false(dec_err.contains("SECRET-VAL-987"))
    h.assert_eq[String](dec_err, dec_rest.step() as String)

  fun _run_restore(spec: _CheckpointSpec, input: _ReadImage)
    : (_Driver iso^ | String)
  =>
    let rest =
      match \exhaustive\ _Checkpoint.restore(spec, input, 1, 262_144)
      | let r: _Restore => r
      | let err: String => return err
      end
    while true do
      match \exhaustive\ rest.step()
      | _StepProgress => None
      | let driver: _Driver iso => return consume driver
      | let err: String => return err
      end
    end
    _Unreachable()
    ""

  fun _forge_image(
    description: String,
    position: U64,
    count: U64,
    entries: Array[(String, _Bytes)] val)
    : _Bytes ?
  =>
    let w = buffered.Writer
    w.write(_Image.magic())
    w.u32_be(description.size().u32())
    w.write(description)
    w.u64_be(position)
    w.u64_be(count)
    for (k, v) in entries.values() do
      w.u32_be(k.size().u32())
      w.u32_be(v.size().u32())
      w.write(k)
      w.write(v)
    end
    let body = _Join(w.done())
    let digest = crypto.Digest.sha256()?
    digest.append(body)?
    _Join([body; digest.final()?])

primitive \nodoc\ _FinishSnap
  fun apply(
    h: (pt.TestHelper | pt.PropertyHelper),
    snap: _Snapshot)
    : USize ?
  =>
    var steps: USize = 0
    while steps < 256 do
      steps = steps + 1
      match \exhaustive\ snap.step()
      | _StepProgress => None
      | _StepDone => return steps
      | let reason: String => h.fail(reason); error
      end
    end
    h.fail("snapshot did not finish")
    error

primitive \nodoc\ _FinishRestore
  fun apply(
    h: (pt.TestHelper | pt.PropertyHelper),
    rest: _Restore)
    : (_Driver iso^, USize) ?
  =>
    var steps: USize = 0
    while steps < 256 do
      steps = steps + 1
      match \exhaustive\ rest.step()
      | _StepProgress => None
      | let driver: _Driver iso => return (consume driver, steps)
      | let reason: String => h.fail(reason); error
      end
    end
    h.fail("restore did not finish")
    error

primitive \nodoc\ _CollectOutputs
  fun apply(
    h: (pt.TestHelper | pt.PropertyHelper),
    driver: _Driver,
    frame: String)
    : Array[String] val ?
  =>
    let results = recover trn Array[String] end
    var action = driver.start(frame.array())
    var turns: USize = 0
    while true do
      turns = turns + 1
      if turns > 64 then error end
      match \exhaustive\ action
      | let _: _Batch => error
      | let output: Array[ByteSeq] val =>
        results.push(String.from_array(_Join(output)))
        h.assert_true(driver.written())
      | let reason: String =>
        h.fail(reason)
        error
      | None => None
      end
      if not driver.pending() then break end
      action = driver.resume()
    end
    consume results

primitive \nodoc\ _SuppressText
  fun apply(text: String, writer: buffered.Writer): Array[ByteSeq] val => []

class \nodoc\ _FrameSpy is _Step[Array[U8] val]
  embed frames: Array[U64] = Array[U64]

  new create() => None

  fun key_counts(out: Array[USize] iso): Array[USize] iso^ =>
    consume out

  fun ref apply(input: Array[U8] val, frame: U64): _Result =>
    frames.push(frame)
    recover val [as ByteSeq: frame.string()] end

primitive \nodoc\ _FailSplit is StatelessComputation[String, String]
  fun name(): String => "FailSplit"

  fun apply(input: String): Iterator[String] ? =>
    if input == "bad" then error end
    _FailIter(input)

class \nodoc\ _FailIter is Iterator[String]
  let _input: String
  var _i: USize = 0

  new create(input: String) => _input = input
  fun has_next(): Bool => _i < _input.size()

  fun ref next(): String ? =>
    if _i >= _input.size() then error end
    let item = _input.trim(_i, _i + 1)
    _i = _i + 1
    if item == "!" then error end
    item

primitive \nodoc\ _SplitWords is StatelessComputation[String, String]
  fun name(): String => "SplitWords"

  fun apply(input: String): Iterator[String] =>
    if input.size() == 0 then return Array[String].values() end
    let parts: Array[String] val = input.split(" ")
    parts.values()

primitive \nodoc\ _WordTag is StateComputation[String, String, _Counter]
  fun name(): String => "WordTag"
  fun initial_state(): _Counter => _Counter

  fun apply(word: String, state: _Counter): String =>
    state.value = state.value + 1
    word + "=" + state.value.string()

class \nodoc\ val _NamedCount is StateComputation[String, String, _Counter]
  let _name: String

  new val create(name': String) => _name = name'
  fun name(): String => _name
  fun initial_state(): _Counter => _Counter
  fun apply(word: String, state: _Counter): String => _Count(word, state)

primitive \nodoc\ _NulSchemaCodec is StateCodec[_Counter]
  fun schema(): String => "counter/1\x00"

  fun encode(state: _Counter box, writer: buffered.Writer)
    : Array[ByteSeq] val
  =>
    _CounterCodec.encode(state, writer)

  fun decode(data: Array[U8] val): _Counter ? =>
    _CounterCodec.decode(data)?

primitive \nodoc\ _SplitChunkCodec is StateCodec[_Counter]
  fun schema(): String => "split-chunk/1"

  fun encode(state: _Counter box, writer: buffered.Writer)
    : Array[ByteSeq] val
  =>
    let full = _Join(_CounterCodec.encode(state, writer))
    [full.trim(0, 4); full.trim(4, 8)]

  fun decode(data: Array[U8] val): _Counter ? =>
    _CounterCodec.decode(data)?

class \nodoc\ val _MaxValueCodec is StateCodec[_Counter]
  let _value: _Bytes

  new val create(value: _Bytes) => _value = value
  fun schema(): String => "max-val/1"

  fun encode(state: _Counter box, writer: buffered.Writer)
    : Array[ByteSeq] val
  =>
    [_value]

  fun decode(data: Array[U8] val): _Counter ? =>
    if data.size() != _value.size() then error end
    let c' = _Counter
    c'.value = 1
    c'

class \nodoc\ val _CountedFraming
  let _spy: _CheckpointCallSpy

  new val create(spy: _CheckpointCallSpy) => _spy = spy

  fun header_length(): USize =>
    _spy.header()
    1

  fun payload_length(data: Array[U8] iso): USize => data.size()
  fun decode(data: _Bytes): String => String.from_array(data)

class \nodoc\ val _CountedStateless is StatelessComputation[String, String]
  let _spy: _CheckpointCallSpy

  new val create(spy: _CheckpointCallSpy) => _spy = spy

  fun name(): String =>
    _spy.stateless()
    "Stateless"

  fun apply(input: String): Iterator[String] => [input].values()

class \nodoc\ val _CountedKeyed is StateComputation[String, String, _Counter]
  let _spy: _CheckpointCallSpy

  new val create(spy: _CheckpointCallSpy) => _spy = spy

  fun name(): String =>
    _spy.keyed()
    "Keyed"

  fun initial_state(): _Counter =>
    _spy.init()
    _Counter

  fun apply(input: String, state: _Counter): String => _Count(input, state)

class \nodoc\ val _CountedStateCodec is StateCodec[_Counter]
  let _spy: _CheckpointCallSpy

  new val create(spy: _CheckpointCallSpy) => _spy = spy

  fun schema(): String =>
    _spy.schema()
    "counted/1"

  fun encode(state: _Counter box, writer: buffered.Writer)
    : Array[ByteSeq] val
  =>
    _spy.encode()
    _CounterCodec.encode(state, writer)

  fun decode(data: Array[U8] val): _Counter ? =>
    _spy.decode()
    _CounterCodec.decode(data)?

actor \nodoc\ _RestoredRunner
  let _h: pt.TestHelper
  let _spy: _CheckpointCallSpy

  new create(h: pt.TestHelper, spy: _CheckpointCallSpy) =>
    _h = h
    _spy = spy

  be run(driver_iso: _Driver iso) =>
    let driver: _Driver = consume driver_iso
    try
      _h.assert_eq[U64](2, driver.completed())
      _h.assert_eq[USize](2, driver._slot_size(0)?)
      _Drain(_h, driver, "alpha", ["2"])?
    else
      _h.fail("restored driver failed")
    end
    _spy.expect(
      where headers = 2,
      stateless_calls = 2,
      keyed_calls = 2,
      inits = 3,
      schemas = 1,
      encodes = 2,
      decodes = 2,
      finish = true)

actor \nodoc\ _CheckpointCallSpy
  let _h: pt.TestHelper
  var _headers: USize = 0
  var _stateless: USize = 0
  var _keyed: USize = 0
  var _inits: USize = 0
  var _schemas: USize = 0
  var _encodes: USize = 0
  var _decodes: USize = 0

  new create(h: pt.TestHelper) => _h = h

  be header() => _headers = _headers + 1
  be stateless() => _stateless = _stateless + 1
  be keyed() => _keyed = _keyed + 1
  be init() => _inits = _inits + 1
  be schema() => _schemas = _schemas + 1
  be encode() => _encodes = _encodes + 1
  be decode() => _decodes = _decodes + 1

  be expect(
    headers: USize,
    stateless_calls: USize,
    keyed_calls: USize,
    inits: USize,
    schemas: USize,
    encodes: USize,
    decodes: USize,
    finish: Bool)
  =>
    _h.assert_eq[USize](headers, _headers)
    _h.assert_eq[USize](stateless_calls, _stateless)
    _h.assert_eq[USize](keyed_calls, _keyed)
    _h.assert_eq[USize](inits, _inits)
    _h.assert_eq[USize](schemas, _schemas)
    _h.assert_eq[USize](encodes, _encodes)
    _h.assert_eq[USize](decodes, _decodes)
    if finish then _h.complete(true) end
