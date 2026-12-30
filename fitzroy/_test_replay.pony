use buffered = "buffered"
use files = "files"
use m = "msgpack"
use net = "net"
use pt = "pony_test"

class \nodoc\ iso _TestCheckpointConfig is pt.UnitTest
  fun name(): String => "replay/checkpoint-config"

  fun apply(h: pt.TestHelper) =>
    let dir = files.FilePath(files.FileAuth(h.env.root), ".")
    match \exhaustive\ MakeCheckpointConfig(dir, "", 1)
    | EmptyRevision =>
      h.assert_eq[String]("empty application revision", EmptyRevision.string())
    | let _: CheckpointConfig | ZeroCheckpointInterval =>
      h.fail("expected EmptyRevision")
    end
    match \exhaustive\ MakeCheckpointConfig(dir, "v1", 0)
    | ZeroCheckpointInterval =>
      h.assert_eq[String](
        "checkpoint interval must be positive", ZeroCheckpointInterval.string())
    | let _: CheckpointConfig | EmptyRevision =>
      h.fail("expected ZeroCheckpointInterval")
    end
    match \exhaustive\ MakeCheckpointConfig(dir, "word-count/1", 100)
    | let cfg: CheckpointConfig =>
      h.assert_eq[String]("word-count/1", cfg._revision())
      h.assert_eq[U64](100, cfg._every_frames())
      h.assert_eq[String](dir.path, cfg._directory().path)
    | let err: CheckpointConfigError =>
      h.fail("unexpected config error: " + err.string())
    end

class \nodoc\ iso _TestReplayWire is pt.UnitTest
  fun name(): String => "replay/wire"

  fun apply(h: pt.TestHelper) ? =>
    _check_resume(h, 0, "s1")?
    _check_resume(h, U64.max_value(), "orders-2026-12-24")?
    _check_resume(h, 7, String.from_array(_PatternBytes(_Limits.bytes(), 66)))?
    try
      _ReplayWire.encode_resume(0, "")?
      h.fail("expected error on empty stream_id")
    end
    try
      _ReplayWire.encode_resume(
        0, String.from_array(_PatternBytes(_Limits.bytes() + 1, 65)))?
      h.fail("expected error on oversized stream_id")
    end

    _check_checkpointed(h, 0)?
    _check_checkpointed(h, U64.max_value())?

    let reader = m.ZeroCopyReader
    match _ReplayWire.decode_inbound(_ReplayTestMsg.data(1, [])?, reader)
    | let d: _ReplayData =>
      h.assert_eq[U64](1, d.frame)
      h.assert_eq[USize](0, d.body.size())
    else h.fail("expected empty DATA")
    end
    let hello: Array[U8] val = "hello".array()
    match _ReplayWire.decode_inbound(_ReplayTestMsg.data(42, hello)?, reader)
    | let d: _ReplayData =>
      h.assert_eq[U64](42, d.frame)
      h.assert_array_eq[U8](hello, d.body)
    else h.fail("expected small DATA")
    end
    let full = _PatternBytes(_Limits.bytes(), 7)
    match _ReplayWire.decode_inbound(_ReplayTestMsg.data(99, full)?, reader)
    | let d: _ReplayData =>
      h.assert_eq[U64](99, d.frame)
      h.assert_array_eq[U8](full, d.body)
    else h.fail("expected 1 MiB DATA")
    end
    let noncompact = _ReplayTestMsg.noncompact_data(1, full)
    h.assert_eq[USize](_ReplayWire.limit(), noncompact.size())
    match _ReplayWire.decode_inbound(noncompact, reader)
    | let d: _ReplayData =>
      h.assert_eq[U64](1, d.frame)
      h.assert_array_eq[U8](full, d.body)
    else h.fail("expected non-compact 1 MiB DATA")
    end

    for pos in [as U64: 0; U64.max_value()].values() do
      match _ReplayWire.decode_inbound(_ReplayTestMsg.finish(pos), reader)
      | let e: _ReplayEnd => h.assert_eq[U64](pos, e.last_frame)
      else h.fail("expected END")
      end
      match _ReplayWire.decode_inbound(_ReplayTestMsg.unavailable(pos), reader)
      | let u: _ReplayUnavailable => h.assert_eq[U64](pos, u.earliest_frame)
      else h.fail("expected UNAVAILABLE")
      end
    end

    let too_big = _PatternBytes(_ReplayWire.limit() + 1, 1)
    h.assert_eq[String](
      "frame exceeds limit",
      _ReplayWire.decode_inbound(too_big, reader) as String)
    let over_body =
      _ReplayTestMsg.data(1, _PatternBytes(_Limits.bytes() + 1, 2))?
    h.assert_eq[String](
      "frame exceeds limit",
      _ReplayWire.decode_inbound(over_body, reader) as String)
    let bad_ver = _ReplayTestMsg.raw_uints([2; 3; 0])
    h.assert_eq[String](
      "unsupported replay protocol version",
      _ReplayWire.decode_inbound(bad_ver, reader) as String)
    let bad_msgs: Array[Array[U8] val] =
      [ _ReplayTestMsg.raw_uints([1; 9; 0])
        _ReplayTestMsg.check_len(h, _Join(_ReplayWire.encode_resume(0, "s")?))?
        _ReplayTestMsg.check_len(h, _Join(_ReplayWire.encode_checkpointed(0)))?
        _ReplayTestMsg.raw_uints([1; 2; 1])
        _ReplayTestMsg.raw_uints([1; 3; 0; 0])
        _ReplayTestMsg.raw_uints([1; 4])
        _ReplayTestMsg.with_trailing(_ReplayTestMsg.finish(0))
        [0xc1]
        [] ]
    for raw in bad_msgs.values() do
      h.assert_eq[String](
        "invalid replay message",
        _ReplayWire.decode_inbound(raw, reader) as String)
    end
    match _ReplayWire.decode_inbound(_ReplayTestMsg.finish(5), reader)
    | let e: _ReplayEnd => h.assert_eq[U64](5, e.last_frame)
    else h.fail("reused reader failed after error")
    end

    let boundaries: Array[U64] val =
      [ 0; 1; 127; 128; 255; 256; 65_535; 65_536
        U32.max_value().u64(); U32.max_value().u64() + 1; U64.max_value() ]
    let pos_gen =
      recover
        pt.Generators.frequency[U64](
          [ (3, pt.Generators.one_of[U64](boundaries))
            (1, pt.Generators.u64()) ])
      end
    let size_gen =
      recover
        pt.Generators.one_of[USize]([0; 1; 31; 32; 255; 256; 1024])
      end
    h.for_all[(U64, USize)](
      recover pt.Generators.zip2[U64, USize](consume pos_gen, consume size_gen)
      end)(
      {(pair, check) ? =>
        (let pos, let n) = pair
        let id = String.from_array(_PatternBytes(n.max(1), 65))
        let res_bytes = _Join(_ReplayWire.encode_resume(pos, id)?)
        let res_body = _ReplayTestMsg.check_len(check, res_bytes)?
        (let rpos, let rid) = _ReplayTestMsg.decode_resume(res_body)?
        check.assert_eq[U64](pos, rpos)
        check.assert_eq[String](id, rid)

        let ck_bytes = _Join(_ReplayWire.encode_checkpointed(pos))
        let ck_body = _ReplayTestMsg.check_len(check, ck_bytes)?
        check.assert_eq[U64](pos, _ReplayTestMsg.decode_checkpointed(ck_body)?)

        let payload = _PatternBytes(n, pos.u8())
        match _ReplayWire.decode_inbound(_ReplayTestMsg.data(pos, payload)?)
        | let d: _ReplayData =>
          check.assert_eq[U64](pos, d.frame)
          check.assert_array_eq[U8](payload, d.body)
        else check.fail("DATA roundtrip failed")
        end
        match _ReplayWire.decode_inbound(_ReplayTestMsg.finish(pos))
        | let e: _ReplayEnd => check.assert_eq[U64](pos, e.last_frame)
        else check.fail("END roundtrip failed")
        end
        match _ReplayWire.decode_inbound(_ReplayTestMsg.unavailable(pos))
        | let u: _ReplayUnavailable =>
          check.assert_eq[U64](pos, u.earliest_frame)
        else check.fail("UNAVAILABLE roundtrip failed")
        end
      })?

  fun _check_resume(h: pt.TestHelper, pos: U64, stream_id: String) ? =>
    let framed = _Join(_ReplayWire.encode_resume(pos, stream_id)?)
    let body = _ReplayTestMsg.check_len(h, framed)?
    (let got_pos, let got_id) = _ReplayTestMsg.decode_resume(body)?
    h.assert_eq[U64](pos, got_pos)
    h.assert_eq[String](stream_id, got_id)

  fun _check_checkpointed(h: pt.TestHelper, pos: U64) ? =>
    let framed = _Join(_ReplayWire.encode_checkpointed(pos))
    let body = _ReplayTestMsg.check_len(h, framed)?
    h.assert_eq[U64](pos, _ReplayTestMsg.decode_checkpointed(body)?)

class \nodoc\ iso _TestReplayLaunch is pt.UnitTest
  fun name(): String => "replay/launch"

  fun apply(h: pt.TestHelper) ? =>
    let root = files.FilePath.mkdtemp(files.FileAuth(h.env.root), "fitz-rl-")?
    h.dispose_when_done(_RemoveDir(root))
    let sink = TCPSinkConfig[String](_Text, "127.0.0.1", 9001)
    let cfg_dir = _SubDir(h, root, "cfg")?
    let ckpt = MakeCheckpointConfig(cfg_dir, "v1", 5) as CheckpointConfig

    let no_codec_app =
      Fitzroy.replay_source[String](
        "Input", ReplaySourceConfig[String](_Word, "127.0.0.1", 0, "s1"))
        .key_by(_Word)
        .to[String, _Counter](_Count, 4)
        .to_sink(sink)
    h.assert_eq[String](
      "config / stage 1 / Count / missing state codec",
      _prep_err(h, "App", no_codec_app, ckpt))
    h.assert_false(files.FilePath.from(cfg_dir, "lock")?.exists())

    let empty_schema_app =
      Fitzroy.replay_source[String](
        "Input", ReplaySourceConfig[String](_Word, "127.0.0.1", 0, "s1"))
        .key_by(_Word)
        .to[String, _Counter](_Count, 4 where state_codec = _EmptySchemaCodec)
        .to_sink(sink)
    h.assert_eq[String](
      "config / stage 1 / Count / empty state codec schema",
      _prep_err(h, "App", empty_schema_app, ckpt))

    let empty_id_app = _replay_app("127.0.0.1", 9001, "")
    h.assert_eq[String](
      "config / empty stream id", _prep_err(h, "App", empty_id_app, ckpt))
    let big_id = String.from_array(_PatternBytes(_Limits.bytes() + 1, 97))
    let big_id_app = _replay_app("127.0.0.1", 9001, big_id)
    h.assert_eq[String](
      "config / stream id too large", _prep_err(h, "App", big_id_app, ckpt))
    let desc_over_id = String.from_array(_PatternBytes(_Limits.bytes(), 97))
    h.assert_eq[String](
      "config / checkpoint description too large",
      _prep_err(h, "App", _replay_app("127.0.0.1", 9001, desc_over_id), ckpt))

    h.assert_eq[String](
      "config / expected numeric source IP address",
      _prep_err(h, "App", _replay_app("localhost", 9001, "s1"), ckpt))
    h.assert_eq[String](
      "config / sink port must be nonzero",
      _prep_err(h, "App", _replay_app("127.0.0.1", 0, "s1"), ckpt))

    let good_app = _replay_app("127.0.0.1", 9001, "s1")

    let ro_caps = recover val files.FileCaps .> set(files.FileRead) end
    let ro_dir = files.FilePath.from(root, "cfg", ro_caps)?
    let ro_ckpt = MakeCheckpointConfig(ro_dir, "v1", 5) as CheckpointConfig
    h.assert_eq[String](
      "checkpoint / storage / missing file capabilities",
      _prep_err(h, "App", good_app, ro_ckpt))

    let target = _SubDir(h, root, "target")?
    let link = files.FilePath.from(root, "link", root.caps)?
    h.assert_true(target.symlink(link))
    let link_ckpt = MakeCheckpointConfig(link, "v1", 5) as CheckpointConfig
    h.assert_eq[String](
      "checkpoint / storage / invalid checkpoint directory",
      _prep_err(h, "App", good_app, link_ckpt))

    let lock_dir = _SubDir(h, root, "locked")?
    let lock_ckpt = MakeCheckpointConfig(lock_dir, "v1", 5) as CheckpointConfig
    let first =
      match \exhaustive\ good_app._prepare_recoverable("App", lock_ckpt)
      | (_, let s: _ReplaySession iso) => consume s
      | let err: String =>
        h.fail("unexpected open failure: " + err)
        error
      end
    h.assert_eq[String](
      "checkpoint / storage / store locked",
      _prep_err(h, "App", good_app, lock_ckpt))
    first.dispose()

    let cross_dir = _SubDir(h, root, "cross")?
    let plain_app =
      Fitzroy.source[String](
        "Input", TCPSourceConfig[String].u32_be(_Word, "127.0.0.1", 0))
        .key_by(_Word)
        .to[String, _Counter](_Count, 4 where state_codec = _CounterCodec)
        .to_sink(sink)
    let plain_spec = plain_app._checkpoint_spec("App", "v1") as _CheckpointSpec
    let plain_store = _Storage.open(cross_dir) as _CheckpointStore
    let plain_driver: _Driver = plain_spec.bind()
    _FinishStoreSnap(h, plain_store.snapshot(plain_driver) as _StoreSnapshot)?
    plain_store.dispose()
    let cross_ckpt =
      MakeCheckpointConfig(cross_dir, "v1", 5) as CheckpointConfig
    h.assert_eq[String](
      "checkpoint / read / incompatible checkpoint description",
      _prep_err(h, "App", good_app, cross_ckpt))
    let reopened = _Storage.open(cross_dir) as _CheckpointStore
    reopened.dispose()

    let stream_dir = _SubDir(h, root, "stream")?
    let stream_ckpt =
      MakeCheckpointConfig(stream_dir, "v1", 5) as CheckpointConfig
    let s1_session: _ReplaySession =
      match \exhaustive\
        good_app._prepare_recoverable("App", stream_ckpt where max_entries = 1)
      | (_, let s: _ReplaySession iso) => consume s
      | let err: String =>
        h.fail("unexpected prepare failure: " + err)
        error
      end
    h.assert_false(s1_session.needs_restore())
    h.assert_array_eq[USize]([0], s1_session.key_counts() as Array[USize] val)
    for key in ["k1"; "k2"; "k3"].values() do
      let _ = s1_session.driver_start(key.array())
      h.assert_true(s1_session.driver_written())
    end
    h.assert_array_eq[USize]([3], s1_session.key_counts() as Array[USize] val)
    h.assert_true(s1_session.start_checkpoint() is None)
    var snap_steps: USize = 0
    var saved: U64 = 0
    while true do
      snap_steps = snap_steps + 1
      h.assert_array_eq[USize]([3], s1_session.key_counts() as Array[USize] val)
      match \exhaustive\ s1_session.step_checkpoint()
      | _StepProgress => None
      | let pos: U64 =>
        saved = pos
        break
      | let err: String =>
        h.fail("snapshot failed: " + err)
        error
      end
    end
    h.assert_true(snap_steps > 1)
    h.assert_eq[U64](3, saved)
    h.assert_array_eq[USize]([3], s1_session.key_counts() as Array[USize] val)
    s1_session.dispose()
    h.assert_true(s1_session.key_counts() is _CountsUnavailable)

    let other_stream_app = _replay_app("127.0.0.1", 9001, "s2")
    h.assert_eq[String](
      "checkpoint / read / incompatible checkpoint description",
      _prep_err(h, "App", other_stream_app, stream_ckpt))

    let mid_dispose: _ReplaySession iso =
      match \exhaustive\
        good_app._prepare_recoverable("App", stream_ckpt where max_entries = 1)
      | (_, let s: _ReplaySession iso) => consume s
      | let err: String =>
        h.fail("unexpected restore prepare failure: " + err)
        error
      end
    h.assert_true(mid_dispose.needs_restore())
    h.assert_true(mid_dispose.step_restore() is _StepProgress)
    mid_dispose.dispose()

    let restored: _ReplaySession iso =
      match \exhaustive\
        good_app._prepare_recoverable("App", stream_ckpt where max_entries = 1)
      | (_, let s: _ReplaySession iso) => consume s
      | let err: String =>
        h.fail("unexpected restore prepare failure: " + err)
        error
      end
    h.assert_true(restored.needs_restore())
    var restore_steps: USize = 0
    var restored_pos: U64 = 0
    while true do
      restore_steps = restore_steps + 1
      h.assert_true(restored.key_counts() is _CountsUnavailable)
      match \exhaustive\ restored.step_restore()
      | _StepProgress => None
      | let pos: U64 =>
        restored_pos = pos
        break
      | let err: String =>
        h.fail("restore failed: " + err)
        error
      end
    end
    h.assert_true(restore_steps > 1)
    h.assert_eq[U64](3, restored_pos)
    let restored_ref: _ReplaySession = consume restored
    h.assert_false(restored_ref.needs_restore())
    h.assert_array_eq[USize]([3], restored_ref.key_counts() as Array[USize] val)
    h.assert_false(restored_ref.has_unsaved_work())
    h.assert_eq[U64](3, restored_ref.completed())
    match restored_ref.driver_start("k1".array())
    | let chunks: Array[ByteSeq] val =>
      h.assert_eq[String]("2", String.from_array(_Join(chunks)))
    else h.fail("expected restored counter value 2 for k1")
    end
    h.assert_array_eq[USize]([3], restored_ref.key_counts() as Array[USize] val)
    restored_ref.dispose()

    let cur_file = files.FilePath.from(stream_dir, "current", stream_dir.caps)?
    let raw_img = _ReadAllBytes(cur_file)?
    let copy = raw_img.clone()
    let last = copy.size() - 1
    copy(last)? = copy(last)? xor 0xff
    let tampered: Array[U8] val = consume copy
    _WriteAllBytes(cur_file, tampered)?
    let bad_restore: _ReplaySession iso =
      match \exhaustive\
        good_app._prepare_recoverable("App", stream_ckpt where max_entries = 1)
      | (_, let s: _ReplaySession iso) => consume s
      | let err: String =>
        h.fail("unexpected corrupt restore prepare failure: " + err)
        error
      end
    var bad_err: String = ""
    while true do
      match \exhaustive\ bad_restore.step_restore()
      | _StepProgress => None
      | let _: U64 =>
        h.fail("expected digest failure on corrupted checkpoint")
        error
      | let err: String =>
        bad_err = err
        break
      end
    end
    h.assert_eq[String]("checkpoint / read / invalid checkpoint image", bad_err)
    h.assert_true(bad_restore.key_counts() is _CountsUnavailable)
    let after_bad_restore = _Storage.open(stream_dir) as _CheckpointStore
    after_bad_restore.dispose()

    let ops_dir = _SubDir(h, root, "ops-fail")?
    let ops_ckpt = MakeCheckpointConfig(ops_dir, "v1", 1) as CheckpointConfig
    let ops: _StoreOps iso = recover iso _FailWriteOps end
    let ops_session: _ReplaySession =
      match \exhaustive\
        good_app._prepare_recoverable("App", ops_ckpt where ops = consume ops)
      | (_, let s: _ReplaySession iso) => consume s
      | let err: String =>
        h.fail("unexpected ops prepare failure: " + err)
        error
      end
    let _ = ops_session.driver_start("k1".array())
    h.assert_true(ops_session.driver_written())
    h.assert_true(ops_session.start_checkpoint() is None)
    var ops_err: String = ""
    while true do
      match \exhaustive\ ops_session.step_checkpoint()
      | _StepProgress => None
      | let _: U64 =>
        h.fail("expected injected ops failure")
        error
      | let err: String =>
        ops_err = err
        break
      end
    end
    h.assert_eq[String]("checkpoint / storage / injected write fail", ops_err)
    h.assert_array_eq[USize]([1], ops_session.key_counts() as Array[USize] val)
    h.assert_false(files.FilePath.from(ops_dir, "pending")?.exists())
    ops_session.dispose()
    let ops_lock = _Storage.open(ops_dir) as _CheckpointStore
    ops_lock.dispose()

  fun _replay_app(
    host: String,
    port: U16,
    stream_id: String)
    : Application[Replayable]
  =>
    let sink = TCPSinkConfig[String](_Text, "127.0.0.1", port)
    Fitzroy.replay_source[String](
      "Input", ReplaySourceConfig[String](_Word, host, 0, stream_id))
      .key_by(_Word)
      .to[String, _Counter](_Count, 4 where state_codec = _CounterCodec)
      .to_sink(sink)

  fun _prep_err(
    h: pt.TestHelper,
    name': String,
    app: Application[Replayable],
    ckpt: CheckpointConfig)
    : String
  =>
    match \exhaustive\ app._prepare_recoverable(name', ckpt)
    | let err: String => err
    | (_, let s: _ReplaySession iso) =>
      s.dispose()
      h.fail("expected prepare failure")
      ""
    end

class \nodoc\ iso _TestReplayPhase is pt.UnitTest
  fun name(): String => "replay/phase"

  fun apply(h: pt.TestHelper) ? =>
    let root = files.FilePath.mkdtemp(files.FileAuth(h.env.root), "fitz-rp-")?
    h.dispose_when_done(_RemoveDir(root))

    let d1 = _SubDir(h, root, "p1")?
    let ctx1 = _FakeReplayContext.with_store(d1, "s1", 1)?
    ctx1.inline_sent = true
    ctx1.phase.on_started(ctx1)
    h.assert_true(ctx1.muted)
    h.assert_eq[USize](1, ctx1.ready_count)
    _assert_resume_frame(h, ctx1.sent_frames(0)?, 0, "s1")?
    let f1 = _ReplayTestMsg.framed_data(1, "a".array())?
    let f2 = _ReplayTestMsg.framed_data(2, "b".array())?
    let f2_part1 = f2.trim(0, 3)
    let f2_part2 = f2.trim(3)
    ctx1.feed(f1)
    ctx1.feed(f2_part1)
    ctx1.phase.start_reading(ctx1)
    h.assert_true(ctx1.muted)
    h.assert_eq[USize](1, ctx1.sink_writes.size())
    ctx1.phase.written(ctx1)
    h.assert_true(_PhaseCheck.checkpointing(ctx1.phase, false))
    h.assert_eq[USize](1, ctx1.scheduled_steps)
    ctx1.drain_checkpoint_steps()
    h.assert_eq[USize](2, ctx1.sent_frames.size())
    _assert_ckpt_frame(h, ctx1.sent_frames(1)?, 1)?
    h.assert_false(ctx1.muted)
    h.assert_true(ctx1.active_timer isnt None)
    ctx1.feed(f2_part2)
    h.assert_true(ctx1.muted)
    ctx1.phase.written(ctx1)
    ctx1.drain_checkpoint_steps()
    h.assert_eq[USize](3, ctx1.sent_frames.size())
    _assert_ckpt_frame(h, ctx1.sent_frames(2)?, 2)?
    ctx1.feed(_ReplayTestMsg.framed_end(2))
    h.assert_true(ctx1.phase is _ReplayEnded)
    h.assert_false(ctx1.muted)
    h.assert_true(ctx1.unmuted_before_close)
    h.assert_eq[USize](1, ctx1.close_calls)
    h.assert_eq[USize](3, ctx1.sent_frames.size())
    ctx1.phase.on_closed(ctx1)
    h.assert_true(ctx1.phase is _ReplayDraining)
    h.assert_eq[U64](2, ctx1.ended_count as U64)
    h.assert_true(_Storage.open(d1) is _StoreLocked)
    ctx1.phase.release_store(ctx1)
    h.assert_true(ctx1.phase is _ReplayClosed)
    h.assert_eq[USize](1, ctx1.store_released_count)
    let check_lock = _Storage.open(d1) as _CheckpointStore
    check_lock.dispose()

    let ctx2 = _FakeReplayContext.synthetic("s2", 50, 100, 100)
    ctx2.inline_sent = true
    ctx2.phase.on_started(ctx2)
    _assert_resume_frame(h, ctx2.sent_frames(0)?, 100, "s2")?
    ctx2.phase.start_reading(ctx2)
    ctx2.feed(_ReplayTestMsg.framed_data(101, "x".array())?)
    ctx2.phase.written(ctx2)
    h.assert_true(ctx2.phase is _ReplayReading)
    h.assert_eq[USize](0, ctx2.scheduled_steps)
    ctx2.feed(_ReplayTestMsg.framed_end(101))
    h.assert_true(_PhaseCheck.checkpointing(ctx2.phase, true))
    ctx2.drain_checkpoint_steps()
    h.assert_eq[USize](2, ctx2.sent_frames.size())
    _assert_ckpt_frame(h, ctx2.sent_frames(1)?, 101)?
    h.assert_true(ctx2.phase is _ReplayEnded)
    h.assert_true(ctx2.unmuted_before_close)
    ctx2.phase.on_closed(ctx2)
    ctx2.phase.release_store(ctx2)
    h.assert_eq[U64](101, ctx2.ended_count as U64)

    let ctx3 = _FakeReplayContext.synthetic("s3", 1, 0, 0 where emit = false)
    ctx3.inline_sent = true
    ctx3.phase.on_started(ctx3)
    ctx3.phase.start_reading(ctx3)
    let combo =
      _Join(
        [ _ReplayTestMsg.framed_data(1, "skip".array())?
          _ReplayTestMsg.framed_end(1) ])
    ctx3.feed(combo)
    h.assert_true(_PhaseCheck.checkpointing(ctx3.phase, false))
    ctx3.drain_checkpoint_steps()
    h.assert_true(ctx3.phase is _ReplayEnded)
    h.assert_eq[USize](2, ctx3.sent_frames.size())
    _assert_ckpt_frame(h, ctx3.sent_frames(1)?, 1)?

    let ctx_zero =
      _FakeReplayContext.synthetic("sz", 5, 0, 0 where emit = false)
    ctx_zero.inline_sent = true
    ctx_zero.phase.on_started(ctx_zero)
    ctx_zero.phase.start_reading(ctx_zero)
    ctx_zero.feed(_ReplayTestMsg.framed_data(1, "skip".array())?)
    h.assert_eq[USize](1, ctx_zero.scheduled_resumes)
    ctx_zero.phase.resume(ctx_zero)
    h.assert_false(ctx_zero.muted)

    let d_exp = _SubDir(h, root, "expand")?
    let ctx_exp = _FakeReplayContext.with_split_store(d_exp, "se", 1, 1)?
    ctx_exp.inline_sent = true
    ctx_exp.phase.on_started(ctx_exp)
    ctx_exp.phase.start_reading(ctx_exp)
    ctx_exp.feed(_ReplayTestMsg.framed_data(1, "alpha beta".array())?)
    h.assert_eq[USize](1, ctx_exp.scheduled_resumes)
    ctx_exp.phase.resume(ctx_exp)
    h.assert_true(ctx_exp.phase is _ReplayWaitingSink)
    h.assert_eq[USize](1, ctx_exp.sink_writes.size())
    ctx_exp.feed(_ReplayTestMsg.framed_data(2, "gamma".array())?)
    ctx_exp.phase.written(ctx_exp)
    h.assert_true(ctx_exp.phase is _ReplayWaitingSink)
    h.assert_eq[USize](2, ctx_exp.sink_writes.size())
    h.assert_eq[USize](0, ctx_exp.scheduled_steps)
    ctx_exp.phase.written(ctx_exp)
    h.assert_true(_PhaseCheck.checkpointing(ctx_exp.phase, false))
    ctx_exp.feed(_ReplayTestMsg.framed_data(3, "delta".array())?)
    ctx_exp.inline_sent = false
    ctx_exp.drain_checkpoint_steps()
    h.assert_true(ctx_exp.scheduled_steps > 1)
    h.assert_true(_PhaseCheck.sending_ack(ctx_exp.phase, false))
    _assert_ckpt_frame(h, ctx_exp.sent_frames(1)?, 1)?
    ctx_exp.feed(_ReplayTestMsg.framed_end(3))
    ctx_exp.inline_sent = true
    ctx_exp.phase.on_sent(ctx_exp, ctx_exp.last_send_id)
    h.assert_true(ctx_exp.phase is _ReplayReading)
    ctx_exp.phase.resume(ctx_exp)
    h.assert_true(ctx_exp.phase is _ReplayWaitingSink)
    h.assert_eq[USize](3, ctx_exp.sink_writes.size())
    ctx_exp.phase.written(ctx_exp)
    h.assert_true(_PhaseCheck.checkpointing(ctx_exp.phase, false))
    ctx_exp.drain_checkpoint_steps()
    _assert_ckpt_frame(h, ctx_exp.sent_frames(2)?, 2)?
    h.assert_true(ctx_exp.phase is _ReplayReading)
    ctx_exp.phase.resume(ctx_exp)
    h.assert_true(ctx_exp.phase is _ReplayWaitingSink)
    h.assert_eq[USize](4, ctx_exp.sink_writes.size())
    ctx_exp.phase.written(ctx_exp)
    h.assert_true(_PhaseCheck.checkpointing(ctx_exp.phase, false))
    ctx_exp.drain_checkpoint_steps()
    _assert_ckpt_frame(h, ctx_exp.sent_frames(3)?, 3)?
    h.assert_true(ctx_exp.phase is _ReplayEnded)
    ctx_exp.phase.on_closed(ctx_exp)
    h.assert_eq[U64](3, ctx_exp.ended_count as U64)
    ctx_exp.phase.release_store(ctx_exp)
    h.assert_true(ctx_exp.phase is _ReplayClosed)

    let c_ack_retry = _FakeReplayContext.synthetic("sr", 1, 0, 0)
    c_ack_retry.inline_sent = true
    c_ack_retry.phase.on_started(c_ack_retry)
    c_ack_retry.phase.start_reading(c_ack_retry)
    c_ack_retry.inline_sent = false
    c_ack_retry.refuse_once = true
    c_ack_retry.feed(_ReplayTestMsg.framed_data(1, "a".array())?)
    c_ack_retry.phase.written(c_ack_retry)
    c_ack_retry.drain_checkpoint_steps()
    h.assert_true(_PhaseCheck.sending_ack(c_ack_retry.phase, false))
    c_ack_retry.phase.on_unthrottled(c_ack_retry)
    c_ack_retry.phase.on_sent(c_ack_retry, c_ack_retry.last_send_id)
    h.assert_true(c_ack_retry.phase is _ReplayReading)
    h.assert_true(c_ack_retry.failed_reason is None)

    let ctx4 = _FakeReplayContext.synthetic("s4", 1, 0, 0)
    ctx4.refuse_once = true
    ctx4.phase.on_started(ctx4)
    h.assert_true(ctx4.phase is _ReplayStarting)
    let t1 = ctx4.active_timer as USize
    ctx4.phase.on_timer(ctx4, t1 + 99)
    h.assert_true(ctx4.failed_reason is None)
    ctx4.phase.on_unthrottled(ctx4)
    ctx4.phase.on_sent(ctx4, ctx4.last_send_id)
    h.assert_true(ctx4.phase is _ReplayAwaitingStart)
    h.assert_eq[USize](1, ctx4.ready_count)
    ctx4.phase.on_timer(ctx4, t1)
    h.assert_true(ctx4.failed_reason is None)

    let max_u64 = U64.max_value()
    let ctx5 = _FakeReplayContext.synthetic("s5", 10, max_u64, max_u64)
    ctx5.inline_sent = true
    ctx5.phase.on_started(ctx5)
    ctx5.phase.start_reading(ctx5)
    ctx5.feed(_ReplayTestMsg.framed_end(max_u64))
    h.assert_true(ctx5.phase is _ReplayEnded)
    ctx5.phase.on_closed(ctx5)
    h.assert_eq[U64](max_u64, ctx5.ended_count as U64)

  fun _assert_resume_frame(
    h: pt.TestHelper,
    framed: Array[U8] val,
    want_pos: U64,
    want_id: String)
    ?
  =>
    let body = _ReplayTestMsg.check_len(h, framed)?
    (let pos, let id) = _ReplayTestMsg.decode_resume(body)?
    h.assert_eq[U64](want_pos, pos)
    h.assert_eq[String](want_id, id)

  fun _assert_ckpt_frame(
    h: pt.TestHelper,
    framed: Array[U8] val,
    want_pos: U64)
    ?
  =>
    let body = _ReplayTestMsg.check_len(h, framed)?
    h.assert_eq[U64](want_pos, _ReplayTestMsg.decode_checkpointed(body)?)

class \nodoc\ iso _TestReplayPhaseErrors is pt.UnitTest
  fun name(): String => "replay/phase-errors"

  fun apply(h: pt.TestHelper) ? =>
    let root = files.FilePath.mkdtemp(files.FileAuth(h.env.root), "fitz-re-")?
    h.dispose_when_done(_RemoveDir(root))

    let c_offer = _FakeReplayContext.synthetic("s1", 1, 0, 0)
    c_offer.connected = false
    c_offer.phase.on_started(c_offer)
    h.assert_eq[String]("setup / write failed", c_offer.failed_reason as String)
    h.assert_true(c_offer.session_disposed)

    let c_sf = _FakeReplayContext.synthetic("s1", 1, 0, 0)
    c_sf.phase.on_start_failure(c_sf)
    h.assert_eq[String](
      "setup / source connection failed", c_sf.failed_reason as String)
    h.assert_true(c_sf.session_disposed)

    let c_conn_close = _FakeReplayContext.synthetic("s1", 1, 0, 0)
    c_conn_close.phase.on_closed(c_conn_close)
    h.assert_eq[String](
      "setup / source connection failed", c_conn_close.failed_reason as String)

    let c_start_close = _FakeReplayContext.synthetic("s1", 1, 0, 0)
    c_start_close.phase.on_started(c_start_close)
    c_start_close.phase.on_closed(c_start_close)
    h.assert_eq[String](
      "setup / source connection failed", c_start_close.failed_reason as String)

    let c_await_close = _FakeReplayContext.synthetic("s1", 1, 0, 0)
    c_await_close.inline_sent = true
    c_await_close.phase.on_started(c_await_close)
    c_await_close.phase.on_closed(c_await_close)
    h.assert_eq[String](
      "setup / source connection failed", c_await_close.failed_reason as String)

    let c_disp = _FakeReplayContext.synthetic("s1", 1, 0, 0)
    c_disp.phase.dispose(c_disp)
    h.assert_true(c_disp.phase is _ReplayClosed)
    h.assert_true(c_disp.session_disposed)
    c_disp.phase.on_started(c_disp)
    h.assert_true(c_disp.phase is _ReplayClosed)
    h.assert_eq[USize](0, c_disp.sent_frames.size())

    let c_start_to = _FakeReplayContext.synthetic("s1", 1, 0, 0)
    c_start_to.phase.on_started(c_start_to)
    c_start_to.phase.on_timer(c_start_to, c_start_to.active_timer as USize)
    h.assert_eq[String](
      "setup / deadline exceeded", c_start_to.failed_reason as String)

    let c_start_tf = _FakeReplayContext.synthetic("s1", 1, 0, 0)
    c_start_tf.phase.on_started(c_start_tf)
    c_start_tf.phase.on_timer_failure(c_start_tf)
    h.assert_eq[String](
      "setup / timer failed", c_start_tf.failed_reason as String)

    let c_start_unth = _FakeReplayContext.synthetic("s1", 1, 0, 0)
    c_start_unth.refuse_once = true
    c_start_unth.phase.on_started(c_start_unth)
    c_start_unth.connected = false
    c_start_unth.phase.on_unthrottled(c_start_unth)
    h.assert_eq[String](
      "setup / write failed", c_start_unth.failed_reason as String)
    h.assert_true(c_start_unth.session_disposed)

    let c_ack_to = _FakeReplayContext.synthetic("s1", 1, 0, 0)
    c_ack_to.inline_sent = true
    c_ack_to.phase.on_started(c_ack_to)
    c_ack_to.phase.start_reading(c_ack_to)
    c_ack_to.inline_sent = false
    c_ack_to.feed(_ReplayTestMsg.framed_data(1, "a".array())?)
    c_ack_to.phase.written(c_ack_to)
    c_ack_to.drain_checkpoint_steps()
    h.assert_true(_PhaseCheck.sending_ack(c_ack_to.phase, false))
    c_ack_to.phase.on_timer(c_ack_to, c_ack_to.active_timer as USize)
    h.assert_eq[String](
      "checkpoint / ack deadline exceeded", c_ack_to.failed_reason as String)

    let c_ack_tf = _FakeReplayContext.synthetic("s1", 1, 0, 0)
    c_ack_tf.inline_sent = true
    c_ack_tf.phase.on_started(c_ack_tf)
    c_ack_tf.phase.start_reading(c_ack_tf)
    c_ack_tf.inline_sent = false
    c_ack_tf.feed(_ReplayTestMsg.framed_data(1, "a".array())?)
    c_ack_tf.phase.written(c_ack_tf)
    c_ack_tf.drain_checkpoint_steps()
    c_ack_tf.phase.on_timer_failure(c_ack_tf)
    h.assert_eq[String](
      "checkpoint / ack timer failed", c_ack_tf.failed_reason as String)

    let c_ack_fail = _FakeReplayContext.synthetic("s1", 1, 0, 0)
    c_ack_fail.inline_sent = true
    c_ack_fail.phase.on_started(c_ack_fail)
    c_ack_fail.phase.start_reading(c_ack_fail)
    c_ack_fail.feed(_ReplayTestMsg.framed_data(1, "a".array())?)
    c_ack_fail.phase.written(c_ack_fail)
    c_ack_fail.connected = false
    c_ack_fail.drain_checkpoint_steps()
    h.assert_eq[String](
      "checkpoint / ack failed", c_ack_fail.failed_reason as String)

    let c_ack_flush = _FakeReplayContext.synthetic("s1", 1, 0, 0)
    c_ack_flush.inline_sent = true
    c_ack_flush.phase.on_started(c_ack_flush)
    c_ack_flush.phase.start_reading(c_ack_flush)
    c_ack_flush.inline_sent = false
    c_ack_flush.refuse_once = true
    c_ack_flush.feed(_ReplayTestMsg.framed_data(1, "a".array())?)
    c_ack_flush.phase.written(c_ack_flush)
    c_ack_flush.drain_checkpoint_steps()
    c_ack_flush.connected = false
    c_ack_flush.phase.on_unthrottled(c_ack_flush)
    h.assert_eq[String](
      "checkpoint / ack failed", c_ack_flush.failed_reason as String)

    let c_in_to = _FakeReplayContext.synthetic("s1", 1, 0, 0)
    c_in_to.inline_sent = true
    c_in_to.phase.on_started(c_in_to)
    c_in_to.phase.start_reading(c_in_to)
    c_in_to.feed([0; 0; 0])
    c_in_to.phase.on_timer(c_in_to, c_in_to.active_timer as USize)
    h.assert_eq[String](
      "input / deadline exceeded", c_in_to.failed_reason as String)

    let c_in_arm = _FakeReplayContext.synthetic("s1", 1, 0, 0)
    c_in_arm.inline_sent = true
    c_in_arm.phase.on_started(c_in_arm)
    c_in_arm.phase.start_reading(c_in_arm)
    c_in_arm.can_arm = false
    c_in_arm.feed([0; 0; 0])
    h.assert_eq[String](
      "input / timer failed", c_in_arm.failed_reason as String)

    let c_in_tf = _FakeReplayContext.synthetic("s1", 1, 0, 0)
    c_in_tf.inline_sent = true
    c_in_tf.phase.on_started(c_in_tf)
    c_in_tf.phase.start_reading(c_in_tf)
    c_in_tf.feed([0; 0; 0])
    c_in_tf.phase.on_timer_failure(c_in_tf)
    h.assert_eq[String]("input / timer failed", c_in_tf.failed_reason as String)
    h.assert_true(c_in_tf.session_disposed)

    let c_end_to = _FakeReplayContext.synthetic("s1", 1, 0, 0)
    c_end_to.inline_sent = true
    c_end_to.phase.on_started(c_end_to)
    c_end_to.phase.start_reading(c_end_to)
    c_end_to.feed(_ReplayTestMsg.framed_end(0))
    c_end_to.phase.on_timer(c_end_to, c_end_to.active_timer as USize)
    h.assert_eq[String](
      "input / close deadline exceeded", c_end_to.failed_reason as String)

    let c_end_arm = _FakeReplayContext.synthetic("s1", 1, 0, 0)
    c_end_arm.inline_sent = true
    c_end_arm.phase.on_started(c_end_arm)
    c_end_arm.phase.start_reading(c_end_arm)
    c_end_arm.can_arm = false
    c_end_arm.feed(_ReplayTestMsg.framed_end(0))
    h.assert_eq[String](
      "input / timer failed", c_end_arm.failed_reason as String)

    let c_end_tf = _FakeReplayContext.synthetic("s1", 1, 0, 0)
    c_end_tf.inline_sent = true
    c_end_tf.phase.on_started(c_end_tf)
    c_end_tf.phase.start_reading(c_end_tf)
    c_end_tf.feed(_ReplayTestMsg.framed_end(0))
    c_end_tf.phase.on_timer_failure(c_end_tf)
    h.assert_eq[String](
      "input / timer failed", c_end_tf.failed_reason as String)
    h.assert_true(c_end_tf.session_disposed)

    let c_ovf = _FakeReplayContext.synthetic("s1", 1, U64.max_value(), 0)
    c_ovf.inline_sent = true
    c_ovf.phase.on_started(c_ovf)
    c_ovf.phase.start_reading(c_ovf)
    c_ovf.feed(_ReplayTestMsg.framed_data(0, "x".array())?)
    h.assert_eq[String](
      "input / record count overflow", c_ovf.failed_reason as String)

    _assert_reading_fail(
      h,
      _ReplayTestMsg.framed_data(2, "x".array())?,
      "input / unexpected frame number")?
    _assert_reading_fail(
      h, _ReplayTestMsg.framed_end(1), "input / end frame mismatch")?
    _assert_reading_fail(
      h,
      _ReplayTestMsg.framed_unavailable(5),
      "input / sender cannot resume from 0 (earliest 5)")?
    _assert_reading_fail(
      h,
      _Join([_ReplayTestMsg.framed_end(0); [1]]),
      "input / unexpected data after end")?
    _assert_reading_fail(
      h, [0xff; 0xff; 0xff; 0xff], "input / frame exceeds limit")?
    _assert_reading_fail(
      h, [0; 0; 0; 1; 0xc1], "input / invalid replay message")?

    let c_stage_err = _FakeReplayContext.synthetic("s1", 1, 0, 0)
    c_stage_err.inline_sent = true
    c_stage_err.fail_start = "stage 1 / boom"
    c_stage_err.phase.on_started(c_stage_err)
    c_stage_err.phase.start_reading(c_stage_err)
    c_stage_err.feed(_ReplayTestMsg.framed_data(1, "x".array())?)
    h.assert_eq[String]("stage 1 / boom", c_stage_err.failed_reason as String)

    let c_read_close = _FakeReplayContext.synthetic("s1", 1, 0, 0)
    c_read_close.inline_sent = true
    c_read_close.phase.on_started(c_read_close)
    c_read_close.phase.start_reading(c_read_close)
    c_read_close.phase.on_closed(c_read_close)
    h.assert_eq[String](
      "input / source closed before end", c_read_close.failed_reason as String)

    let c_wait_close = _FakeReplayContext.synthetic("s1", 1, 0, 0)
    c_wait_close.inline_sent = true
    c_wait_close.phase.on_started(c_wait_close)
    c_wait_close.phase.start_reading(c_wait_close)
    c_wait_close.feed(_ReplayTestMsg.framed_data(1, "a".array())?)
    c_wait_close.phase.on_closed(c_wait_close)
    h.assert_eq[String](
      "input / source closed before end", c_wait_close.failed_reason as String)

    let c_cp_close = _FakeReplayContext.synthetic("s1", 1, 0, 0)
    c_cp_close.inline_sent = true
    c_cp_close.phase.on_started(c_cp_close)
    c_cp_close.phase.start_reading(c_cp_close)
    c_cp_close.feed(_ReplayTestMsg.framed_data(1, "a".array())?)
    c_cp_close.phase.written(c_cp_close)
    c_cp_close.phase.on_closed(c_cp_close)
    h.assert_eq[String](
      "input / source closed before end", c_cp_close.failed_reason as String)

    let c_cp_end_close = _FakeReplayContext.synthetic("s1", 10, 1, 0)
    c_cp_end_close.inline_sent = true
    c_cp_end_close.phase.on_started(c_cp_end_close)
    c_cp_end_close.phase.start_reading(c_cp_end_close)
    c_cp_end_close.feed(_ReplayTestMsg.framed_end(1))
    c_cp_end_close.phase.on_closed(c_cp_end_close)
    h.assert_eq[String](
      "checkpoint / source closed during final checkpoint",
      c_cp_end_close.failed_reason as String)

    let c_ack_mid_close = _FakeReplayContext.synthetic("s1", 1, 0, 0)
    c_ack_mid_close.inline_sent = true
    c_ack_mid_close.phase.on_started(c_ack_mid_close)
    c_ack_mid_close.phase.start_reading(c_ack_mid_close)
    c_ack_mid_close.inline_sent = false
    c_ack_mid_close.feed(_ReplayTestMsg.framed_data(1, "a".array())?)
    c_ack_mid_close.phase.written(c_ack_mid_close)
    c_ack_mid_close.drain_checkpoint_steps()
    h.assert_true(_PhaseCheck.sending_ack(c_ack_mid_close.phase, false))
    c_ack_mid_close.phase.on_closed(c_ack_mid_close)
    h.assert_eq[String](
      "input / source closed before end",
      c_ack_mid_close.failed_reason as String)
    h.assert_true(c_ack_mid_close.session_disposed)

    let c_start_cp_err = _FakeReplayContext.synthetic("s1", 1, 0, 0)
    c_start_cp_err.inline_sent = true
    c_start_cp_err.fail_start_cp = "checkpoint / storage / create failed"
    c_start_cp_err.phase.on_started(c_start_cp_err)
    c_start_cp_err.phase.start_reading(c_start_cp_err)
    c_start_cp_err.feed(_ReplayTestMsg.framed_data(1, "a".array())?)
    c_start_cp_err.phase.written(c_start_cp_err)
    h.assert_eq[String](
      "checkpoint / storage / create failed",
      c_start_cp_err.failed_reason as String)
    h.assert_true(c_start_cp_err.session_disposed)

    let c_ack_end_close = _FakeReplayContext.synthetic("s1", 10, 1, 0)
    c_ack_end_close.inline_sent = true
    c_ack_end_close.phase.on_started(c_ack_end_close)
    c_ack_end_close.phase.start_reading(c_ack_end_close)
    c_ack_end_close.inline_sent = false
    c_ack_end_close.feed(_ReplayTestMsg.framed_end(1))
    c_ack_end_close.drain_checkpoint_steps()
    h.assert_true(_PhaseCheck.sending_ack(c_ack_end_close.phase, true))
    c_ack_end_close.phase.on_closed(c_ack_end_close)
    h.assert_eq[String](
      "checkpoint / ack failed", c_ack_end_close.failed_reason as String)

    let c_ack_end_bytes = _FakeReplayContext.synthetic("s1", 10, 1, 0)
    c_ack_end_bytes.inline_sent = true
    c_ack_end_bytes.phase.on_started(c_ack_end_bytes)
    c_ack_end_bytes.phase.start_reading(c_ack_end_bytes)
    c_ack_end_bytes.inline_sent = false
    c_ack_end_bytes.feed(_ReplayTestMsg.framed_end(1))
    c_ack_end_bytes.drain_checkpoint_steps()
    h.assert_true(_PhaseCheck.sending_ack(c_ack_end_bytes.phase, true))
    c_ack_end_bytes.feed([7])
    h.assert_eq[String](
      "input / unexpected data after end",
      c_ack_end_bytes.failed_reason as String)

    let c_ended_bytes = _FakeReplayContext.synthetic("s1", 1, 0, 0)
    c_ended_bytes.inline_sent = true
    c_ended_bytes.phase.on_started(c_ended_bytes)
    c_ended_bytes.phase.start_reading(c_ended_bytes)
    c_ended_bytes.feed(_ReplayTestMsg.framed_end(0))
    c_ended_bytes.feed([42])
    h.assert_eq[String](
      "input / unexpected data after end",
      c_ended_bytes.failed_reason as String)

    let c_cp_bytes = _FakeReplayContext.synthetic("s1", 10, 1, 0)
    c_cp_bytes.inline_sent = true
    c_cp_bytes.phase.on_started(c_cp_bytes)
    c_cp_bytes.phase.start_reading(c_cp_bytes)
    c_cp_bytes.feed(_ReplayTestMsg.framed_end(1))
    h.assert_true(_PhaseCheck.checkpointing(c_cp_bytes.phase, true))
    c_cp_bytes.feed([9])
    h.assert_eq[String](
      "input / unexpected data after end", c_cp_bytes.failed_reason as String)

    let d_err = _SubDir(h, root, "cp-ops-err")?
    let c_cp_err =
      _FakeReplayContext.with_store(
        d_err, "s1", 1 where ops = recover iso _FailWriteOps end)?
    c_cp_err.inline_sent = true
    c_cp_err.phase.on_started(c_cp_err)
    c_cp_err.phase.start_reading(c_cp_err)
    c_cp_err.feed(_ReplayTestMsg.framed_data(1, "k".array())?)
    c_cp_err.phase.written(c_cp_err)
    c_cp_err.drain_checkpoint_steps()
    h.assert_eq[String](
      "checkpoint / storage / injected write fail",
      c_cp_err.failed_reason as String)
    h.assert_true(c_cp_err.phase is _ReplayClosed)
    h.assert_false(files.FilePath.from(d_err, "pending")?.exists())
    let check_err_lock = _Storage.open(d_err) as _CheckpointStore
    check_err_lock.dispose()

    let d2 = _SubDir(h, root, "mid-cp")?
    let c_mid = _FakeReplayContext.with_store(d2, "s1", 1)?
    c_mid.inline_sent = true
    c_mid.phase.on_started(c_mid)
    c_mid.phase.start_reading(c_mid)
    c_mid.feed(_ReplayTestMsg.framed_data(1, "k".array())?)
    c_mid.phase.written(c_mid)
    h.assert_true(_PhaseCheck.checkpointing(c_mid.phase, false))
    h.assert_true(files.FilePath.from(d2, "pending")?.exists())
    c_mid.phase.dispose(c_mid)
    h.assert_true(c_mid.phase is _ReplayClosed)
    h.assert_false(files.FilePath.from(d2, "pending")?.exists())
    c_mid.phase.step_checkpoint(c_mid)
    h.assert_true(c_mid.phase is _ReplayClosed)
    let reopened = _Storage.open(d2) as _CheckpointStore
    reopened.dispose()

    let c_drain = _FakeReplayContext.synthetic("s1", 1, 0, 0)
    c_drain.inline_sent = true
    c_drain.phase.on_started(c_drain)
    c_drain.phase.start_reading(c_drain)
    c_drain.feed(_ReplayTestMsg.framed_end(0))
    c_drain.phase.on_closed(c_drain)
    h.assert_true(c_drain.phase is _ReplayDraining)
    c_drain.phase.dispose(c_drain)
    h.assert_true(c_drain.phase is _ReplayClosed)
    h.assert_true(c_drain.session_disposed)
    h.assert_eq[USize](0, c_drain.hard_close_calls)

  fun _assert_reading_fail(
    h: pt.TestHelper,
    bytes: Array[U8] val,
    expected: String)
    ?
  =>
    let ctx = _FakeReplayContext.synthetic("s1", 1, 0, 0)
    ctx.inline_sent = true
    ctx.phase.on_started(ctx)
    ctx.phase.start_reading(ctx)
    ctx.feed(bytes)
    h.assert_eq[String](expected, ctx.failed_reason as String)
    h.assert_true(ctx.phase is _ReplayClosed)
    h.assert_true(ctx.session_disposed)

class \nodoc\ _FailWriteOps is _StoreOps
  fun ref after_write(): (String | None) =>
    "checkpoint / storage / injected write fail"

  fun ref after_sync(): (String | None) => None
  fun ref after_rename(): (String | None) => None
  fun ref after_publish(): (String | None) => None

primitive \nodoc\ _ReplayTestMsg
  fun data(frame: U64, body: Array[U8] val): Array[U8] val ? =>
    let out: buffered.Writer = buffered.Writer
    m.MessagePackEncoder.array(out, 4)
    m.MessagePackEncoder.uint(out, 1)
    m.MessagePackEncoder.uint(out, 2)
    m.MessagePackEncoder.uint(out, frame)
    m.MessagePackEncoder.bin(out, body)?
    _Join(out.done())

  fun framed_data(frame: U64, body: Array[U8] val): Array[U8] val ? =>
    _add_len(data(frame, body)?)

  fun noncompact_data(frame: U64, body: Array[U8] val): Array[U8] val =>
    let out: buffered.Writer = buffered.Writer
    // array_32 (5) + 3 * uint_64 (27) + bin_32 (5) + body.
    out.u8(0xdd)
    out.u32_be(4)
    out.u8(0xcf)
    out.u64_be(1)
    out.u8(0xcf)
    out.u64_be(2)
    out.u8(0xcf)
    out.u64_be(frame)
    out.u8(0xc6)
    out.u32_be(body.size().u32())
    let chunks = out.done()
    chunks.push(body)
    _Join(consume chunks)

  fun finish(last_frame: U64): Array[U8] val =>
    raw_uints([1; 3; last_frame])

  fun framed_end(last_frame: U64): Array[U8] val =>
    _add_len(finish(last_frame))

  fun unavailable(earliest: U64): Array[U8] val =>
    raw_uints([1; 4; earliest])

  fun framed_unavailable(earliest: U64): Array[U8] val =>
    _add_len(unavailable(earliest))

  fun raw_uints(values: Array[U64] val): Array[U8] val =>
    let out: buffered.Writer = buffered.Writer
    m.MessagePackEncoder.array(out, values.size().u32())
    for v in values.values() do
      m.MessagePackEncoder.uint(out, v)
    end
    _Join(out.done())

  fun with_trailing(body: Array[U8] val): Array[U8] val =>
    _Join([body; [0]])

  fun check_len(
    h: (pt.TestHelper | pt.PropertyHelper),
    framed: Array[U8] val)
    : Array[U8] val ?
  =>
    h.assert_true(framed.size() >= 4)
    let raw = framed.read_u32(0)?
    let declared = ifdef littleendian then raw.bswap() else raw end
    h.assert_eq[USize](framed.size() - 4, declared.usize())
    framed.trim(4)

  fun decode_resume(body: Array[U8] val): (U64, String) ? =>
    let reader = m.ZeroCopyReader
    reader.append(body)
    if m.MessagePackZeroCopyDecoder.array(reader)? != 4 then error end
    if m.MessagePackZeroCopyDecoder.uint(reader)? != 1 then error end
    if m.MessagePackZeroCopyDecoder.uint(reader)? != 1 then error end
    let pos = m.MessagePackZeroCopyDecoder.uint(reader)?
    let id = m.MessagePackZeroCopyDecoder.byte_array(reader)?
    if reader.size() != 0 then error end
    (pos, String.from_array(id))

  fun decode_checkpointed(body: Array[U8] val): U64 ? =>
    let reader = m.ZeroCopyReader
    reader.append(body)
    if m.MessagePackZeroCopyDecoder.array(reader)? != 3 then error end
    if m.MessagePackZeroCopyDecoder.uint(reader)? != 1 then error end
    if m.MessagePackZeroCopyDecoder.uint(reader)? != 5 then error end
    let pos = m.MessagePackZeroCopyDecoder.uint(reader)?
    if reader.size() != 0 then error end
    pos

  fun _add_len(body: Array[U8] val): Array[U8] val =>
    let out: buffered.Writer = buffered.Writer
    out.u32_be(body.size().u32())
    let chunks = out.done()
    chunks.push(body)
    _Join(consume chunks)

type _TestInputSession is (_ReplaySession | _CommittedReplay | _PairedReplay)

class \nodoc\ _FakeReplayContext is (_ReplayContext & _Sender)
  var phase: _ReplayPhase = _ReplayConnecting
  embed _frames: _Frames = _Frames(_ReplayWire.limit())
  embed _reader: m.ZeroCopyReader = m.ZeroCopyReader
  embed _send: _Send = _Send
  let _session: (_TestInputSession | None)
  let _stream_id: String
  let _every_frames: U64
  let _emit: Bool
  var _completed: U64
  var _last_saved: U64
  var _waiting: Bool = false
  var muted: Bool = false
  var unmuted_before_close: Bool = false
  var close_calls: USize = 0
  var hard_close_calls: USize = 0
  var ready_count: USize = 0
  var ended_count: (U64 | None) = None
  var store_released_count: USize = 0
  var failed_reason: (String | None) = None
  var fail_start: (String | None) = None
  var fail_start_cp: (String | None) = None
  var session_disposed: Bool = false
  var scheduled_resumes: USize = 0
  var scheduled_steps: USize = 0
  var connected: Bool = true
  var refuse_once: Bool = false
  var can_arm: Bool = true
  var inline_sent: Bool = false
  var last_send_id: USize = 0
  var _next_timer: USize = 1
  var active_timer: (USize | None) = None
  embed sent_frames: Array[Array[U8] val] = Array[Array[U8] val]
  embed sink_writes: Array[Array[ByteSeq] val] = Array[Array[ByteSeq] val]

  new with_store(
    dir: files.FilePath,
    stream_id': String,
    every: U64,
    max_entries: USize = 64,
    ops: (_StoreOps iso | None) = None)
    ?
  =>
    let sink = TCPSinkConfig[String](_Text, "127.0.0.1", 9001)
    let app =
      Fitzroy.replay_source[String](
        "Input", ReplaySourceConfig[String](_Word, "127.0.0.1", 0, stream_id'))
        .key_by(_Word)
        .to[String, _Counter](_Count, 4 where state_codec = _CounterCodec)
        .to_sink(sink)
    let ckpt = MakeCheckpointConfig(dir, "v1", every) as CheckpointConfig
    let opened: _ReplaySession =
      match \exhaustive\
        app._prepare_recoverable(
          "App", ckpt where max_entries = max_entries, ops = consume ops)
      | (_, let s: _ReplaySession iso) => consume s
      | let _: String => error
      end
    _session = opened
    _stream_id = stream_id'
    _every_frames = every
    _emit = true
    _completed = 0
    _last_saved = 0

  new with_split_store(
    dir: files.FilePath,
    stream_id': String,
    every: U64,
    max_entries: USize)
    ?
  =>
    let sink = TCPSinkConfig[String](_Text, "127.0.0.1", 9001)
    let app =
      Fitzroy.replay_source[String](
        "Input", ReplaySourceConfig[String](_Word, "127.0.0.1", 0, stream_id'))
        .to(_SplitWords where max_outputs = 8)
        .key_by(_Word)
        .to[String, _Counter](_Count, 8 where state_codec = _CounterCodec)
        .to_sink(sink)
    let ckpt = MakeCheckpointConfig(dir, "v1", every) as CheckpointConfig
    let opened: _ReplaySession =
      match \exhaustive\
        app._prepare_recoverable("App", ckpt where max_entries = max_entries)
      | (_, let s: _ReplaySession iso) => consume s
      | let _: String => error
      end
    _session = opened
    _stream_id = stream_id'
    _every_frames = every
    _emit = true
    _completed = 0
    _last_saved = 0

  new prepared(s: _ReplaySession) =>
    _session = s
    _stream_id = s.stream_id()
    _every_frames = 0
    _emit = false
    _completed = 0
    _last_saved = 0

  new committed(s: (_CommittedReplay | _PairedReplay)) =>
    _session = s
    _stream_id = s.stream_id()
    _every_frames = 0
    _emit = false
    _completed = 0
    _last_saved = 0

  new synthetic(
    stream_id': String,
    every: U64,
    completed': U64,
    last_saved': U64,
    emit: Bool = true)
  =>
    _session = None
    _stream_id = stream_id'
    _every_frames = every
    _emit = emit
    _completed = completed'
    _last_saved = last_saved'

  fun ref feed(bytes: Array[U8] val) =>
    phase.on_received(this, recover iso bytes.clone() end)

  fun ref drain_checkpoint_steps() =>
    while true do
      match phase
      | let _: _ReplayCheckpointing => phase.step_checkpoint(this)
      else break
      end
    end

  fun ref send(data: Array[ByteSeq] val): net.SendResult =>
    if not connected then return net.SendErrorNotConnected end
    if refuse_once then
      refuse_once = false
      return net.SendErrorNotWriteable
    end
    sent_frames.push(_Join(data))
    last_send_id = last_send_id + 1
    let id = last_send_id
    phase.on_send_accepted(this, id)
    if inline_sent then phase.on_sent(this, id) end
    net.SendAccepted

  fun ref arm(): Bool => arm_deadline()
  fun ref cancel() => cancel_deadline()

  fun ref set_phase(next: _ReplayPhase) => phase = next
  fun ref mute() => muted = true
  fun ref unmute() => muted = false

  fun ref close_socket() =>
    close_calls = close_calls + 1
    if not muted then unmuted_before_close = true end

  fun ref hard_close() =>
    hard_close_calls = hard_close_calls + 1
    if hard_close_calls == 1 then phase.on_closed(this) end

  fun ref arm_deadline(): Bool =>
    if active_timer isnt None then return true end
    if not can_arm then return false end
    active_timer = _next_timer
    _next_timer = _next_timer + 1
    true

  fun ref cancel_deadline() => active_timer = None

  fun ref deadline_fired(id: USize): Bool =>
    match active_timer
    | let cur: USize if cur == id =>
      active_timer = None
      true
    else false
    end

  fun ref send_offer(data: Array[ByteSeq] val): Bool => _send.offer(data, this)
  fun ref send_flush(): Bool => _send.flush(this)
  fun ref send_accepted(id: USize) => _send.accepted(id)
  fun ref send_sent(id: USize): Bool => _send.sent(id, this)
  fun ref send_expired(): Bool => _send.expired(false) isnt None
  fun ref send_close() => _send.close()
  fun ref receive_bytes(data: Array[U8] iso) => _frames.receive(consume data)
  fun ref frames_empty(): Bool => _frames.empty()

  fun ref frames_next(): (Array[U8] val | _Oversized | _InvalidHeader | None) =>
    _frames.next()

  fun ref decode_inbound(data: Array[U8] val): (_ReplayInbound | String) =>
    _ReplayWire.decode_inbound(data, _reader)

  fun stream_id(): String =>
    match _session
    | let s: _TestInputSession box => s.stream_id()
    else _stream_id
    end

  fun completed(): U64 =>
    match _session
    | let s: _TestInputSession box => s.completed()
    else _completed
    end

  fun should_checkpoint(): Bool =>
    match _session
    | let s: _TestInputSession box =>
      s.should_checkpoint()
    else
      (not _waiting) and (_completed > _last_saved) and
        ((_completed - _last_saved) >= _every_frames)
    end

  fun has_unsaved_work(): Bool =>
    match _session
    | let s: _TestInputSession box => s.has_unsaved_work()
    else _completed > _last_saved
    end

  fun driver_pending(): Bool =>
    match _session
    | let s: _TestInputSession box => s.driver_pending()
    else false
    end

  fun ref flush_windows(): (Bool | String) =>
    match _session
    | let local: (_ReplaySession | _CommittedReplay) => local.flush_windows()
    else false
    end

  fun ref driver_start(payload: Array[U8] val): _ReplayAction =>
    match fail_start
    | let err: String => return err
    end
    match _session
    | let s: _TestInputSession => s.driver_start(payload)
    else
      if _emit then
        _waiting = true
        [payload]
      else
        _completed = _completed + 1
        None
      end
    end

  fun ref driver_resume(): _ReplayAction =>
    match _session
    | let s: _TestInputSession => s.driver_resume()
    else None
    end

  fun ref driver_written(): Bool =>
    match _session
    | let s: _ReplaySession => s.driver_written()
    else
      if not _waiting then return false end
      _waiting = false
      _completed = _completed + 1
      true
    end

  fun ref driver_close(): (String | None) =>
    match _session
    | let s: _TestInputSession => s.driver_close()
    else None
    end

  fun ref start_checkpoint(): _ReplayCheckpointStart =>
    match fail_start_cp
    | let err: String => return err
    end
    match _session
    | let s: _ReplaySession => s.start_checkpoint()
    | let s: _CommittedReplay => s.start_checkpoint()
    | let s: _PairedReplay => s.start_checkpoint()
    else None
    end

  fun ref start_local_commit(cp_id: U64, digest: _Bytes): (String | None) =>
    "checkpoint / write / not coordinated"

  fun ref step_checkpoint()
    : (_StepProgress | U64 | _ReplayWaitDownstream | String)
  =>
    match _session
    | let s: _ReplaySession => s.step_checkpoint()
    | let s: _CommittedReplay => s.step_checkpoint()
    else
      _last_saved = _completed
      _completed
    end

  fun ref finish_downstream_commit(cp_id: U64): (U64 | String) =>
    "checkpoint / write / not coordinated"

  fun ref stop_replay(reason: (String | None)) =>
    match _session
    | let s: _CommittedReplay =>
      _ReplayOps.retire(this, phase, true)
      match reason
      | let err: String => s.stop(err)
      else s.stop("input / cancelled")
      end
    | let s: _PairedReplay => s.stop(this, phase, true, reason)
    else _ReplayOps.stop_session(this, reason)
    end

  fun ref write_record(record: _WorkerRecord) =>
    match _session
    | let s: _CommittedReplay => s.write(record)
    else _Unreachable()
    end

  fun ref dispose_session() =>
    session_disposed = true
    match _session
    | let s: _ReplaySession => s.dispose()
    end

  fun ref write_sink(output: Array[ByteSeq] val) => sink_writes.push(output)
  fun ref schedule_resume() => scheduled_resumes = scheduled_resumes + 1
  fun ref schedule_checkpoint_step() => scheduled_steps = scheduled_steps + 1

  fun ref notify_ready() =>
    ready_count = ready_count + 1
    match _session
    | let s: _PairedReplay => s.ready()
    end

  fun ref notify_end_input(count: U64) =>
    ended_count = count
    match _session
    | let s: _PairedReplay => s.finish(this)
    end

  fun ref notify_store_released() =>
    store_released_count = store_released_count + 1

  fun ref notify_failed(reason: String) => failed_reason = reason

primitive \nodoc\ _PhaseCheck
  fun checkpointing(phase: _ReplayPhase, ending: Bool): Bool =>
    match phase
    | let cp: _ReplayCheckpointing => cp.ending == ending
    else false
    end

  fun sending_ack(phase: _ReplayPhase, ending: Bool): Bool =>
    match phase
    | let ack: _ReplaySendingAck => ack.ending == ending
    else false
    end
