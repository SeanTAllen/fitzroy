use files = "files"
use m = "msgpack"
use net = "net"
use pt = "pony_test"
use time = "time"

class \nodoc\ iso _TestCoordWireV2 is pt.UnitTest
  fun name(): String => "coord/wire-v2"

  fun apply(h: pt.TestHelper) ? =>
    let app = _CoordApp.two_keyed()
    let job = app._coordinated_job("App", "rev/1", 4, 3) as _CoordinatedJob
    let other_job =
      app._coordinated_job("App", "rev/2", 4, 3) as _CoordinatedJob
    let cid: _Bytes = recover val Array[U8].init(0x2A, 16) end
    let dig: _Bytes = recover val Array[U8].init(0x7B, 32) end
    let zd = _DigestBytes.zero()
    let sd = _DigestBytes.sha256("spec")?
    let ep_val: U64 = 0x0102_0304_0506_0708
    let seq_val: U64 = 0x1112_1314_1516_1718
    let pos_val: U64 = 0x2122_2324_2526_2728
    let max_u64 = U64.max_value()

    _test_hello_roundtrips(h, job, other_job, cid, sd, zd, ep_val, pos_val)?
    _test_recover_roundtrips(h, job, cid, dig, ep_val, pos_val, max_u64)?
    _test_control_roundtrips(
      h, job, dig, ep_val, seq_val, pos_val, max_u64)?
    _test_reject_validation_and_clamping(h, job)?
    _test_invalid_encodes_and_decodes(h, job, other_job, cid, dig, sd)
    _test_reused_reader_and_boundaries(h, job, ep_val, pos_val)?

  fun _test_hello_roundtrips(
    h: pt.TestHelper,
    job: _CoordinatedJob,
    other_job: _CoordinatedJob,
    cid: _Bytes,
    sd: _Bytes,
    zd: _Bytes,
    ep_val: U64,
    pos_val: U64)
    ?
  =>
    let max_u64 = U64.max_value()
    let states: Array[_ListenerDiskState] =
      [ _ListenerDiskState(None, None, None)
        _ListenerDiskState(
          _EpochRecord(_CoordListenerRole, cid, ep_val, 0, sd), None, None)
        _ListenerDiskState(
          _EpochRecord(_CoordListenerRole, cid, max_u64, 0, sd),
          _ImageMeta(1, pos_val, ep_val, zd),
          _ImageMeta(2, max_u64, max_u64, zd)) ]
    for st in states.values() do
      let enc = _CoordSignals.encode(_CoordHello(st), job)?
      let raw = _CoordApp.strip_prefix(enc)?
      let dec = _CoordSignals.decode(raw, job)? as _CoordHello
      _assert_disk_eq(h, st, dec.state)?
      h.assert_true(_CoordSignals.decode(raw, other_job)? is _CoordMismatch)
      _assert_invalid_variants(h, job, raw)?
      _assert_decode_err(h, other_job, _Join([raw; [as U8: 0]]))
    end

  fun _test_recover_roundtrips(
    h: pt.TestHelper,
    job: _CoordinatedJob,
    cid: _Bytes,
    dig: _Bytes,
    ep_val: U64,
    pos_val: U64,
    max_u64: U64)
    ?
  =>
    let actions: Array[_RecoveryAction] =
      [ _ActionFresh
        _ActionDiscardPreparedAndFresh
        _ActionRestoreCurrent(1, pos_val, 1, dig)
        _ActionDiscardPreparedAndRestoreCurrent(2, pos_val, ep_val - 1, dig)
        _ActionRollForwardPrepared(max_u64, max_u64, ep_val - 1, dig) ]
    for act in actions.values() do
      let msg = _RecoverMsg(cid, ep_val, act)
      h.assert_true(msg.valid())
      let enc = _CoordSignals.encode(_CoordRecover(msg), job)?
      let raw = _CoordApp.strip_prefix(enc)?
      let dec = _CoordSignals.decode(raw, job)? as _CoordRecover
      h.assert_eq[U64](ep_val, dec.msg.active_epoch)
      h.assert_true(_DigestBytes.equal(cid, dec.msg.cluster_id))
      _assert_action_eq(h, act, dec.msg.action)?
      _assert_invalid_variants(h, job, raw)?
    end

  fun _test_control_roundtrips(
    h: pt.TestHelper,
    job: _CoordinatedJob,
    dig: _Bytes,
    ep_val: U64,
    seq_val: U64,
    pos_val: U64,
    max_u64: U64)
    ?
  =>
    let max_reason =
      String.from_array(recover val Array[U8].init('r', 4096) end)
    let controls: Array[_CoordControl] =
      [ _CoordReady(ep_val)
        _CoordReady(max_u64)
        _CoordStarted(ep_val)
        _CoordBusy(0, 0)
        _CoordBusy(ep_val, 0)
        _CoordBusy(ep_val, seq_val)
        _CoordCredit(ep_val, seq_val)
        _CoordEnd(ep_val, 0, 0)
        _CoordEnd(max_u64, max_u64, max_u64)
        _CoordDrained(ep_val, seq_val, pos_val)
        _CoordConfirm(ep_val, seq_val, pos_val)
        _CoordReject("checkpoint / stale epoch")
        _CoordReject(max_reason)
        _CoordPrepare(ep_val, 3, pos_val)
        _CoordPrepared(ep_val, 3, dig)
        _CoordCommit(ep_val, 3)
        _CoordCommitted(ep_val, 3) ]
    for ctrl in controls.values() do
      let enc = _CoordSignals.encode(ctrl, job)?
      let raw = _CoordApp.strip_prefix(enc)?
      let decoded = _CoordSignals.decode(raw, job)?
      _assert_ctrl_eq(h, ctrl, decoded)?
      _assert_invalid_variants(h, job, raw)?
    end

    let tx = _Transfer.for_epoch(ep_val)?
    let pkt = tx([as ByteSeq: "payload"], pos_val, "k") as Array[ByteSeq] val
    let body = _CoordApp.strip_prefix(pkt)?
    h.assert_true(_CoordSignals.decode(body, job)? is _CoordData)

  fun _test_reject_validation_and_clamping(
    h: pt.TestHelper,
    job: _CoordinatedJob)
    ?
  =>
    let bad_reasons: Array[String] =
      [ ""
        String.from_array(recover val Array[U8].init('r', 4097) end)
        "line1\nline2"
        "bad\rreason"
        "nul\x00byte"
        "esc\x1b[31mred"
        "del\x7fchar"
        String.from_array([0xc2; 0x85])
        String.from_array([0xe2; 0x80; 0xa8])
        String.from_array([0xe2; 0x80; 0xa9])
        String.from_array([0xd8; 0x9c])
        String.from_array([0xe2; 0x80; 0x8e])
        String.from_array([0xe2; 0x80; 0xae])
        String.from_array([0xe2; 0x81; 0xa6])
        String.from_array([0xff; 0xfe]) ]
    for r in bad_reasons.values() do
      h.assert_false(_CoordSignals.valid_reject_reason(r))
      h.assert_error({()? => _CoordSignals.encode(_CoordReject(r), job)? })
      let w = _raw_reject(r)
      _assert_decode_err(h, job, w)
    end

    h.assert_error({()? => _CoordSignals.wire_reject_reason("")? })
    h.assert_eq[String]("ok", _CoordSignals.wire_reject_reason("ok")?)
    let mb_valid = String.from_array([0xc3; 0xa9; 0xe2; 0x82; 0xac])
    h.assert_true(_CoordSignals.valid_reject_reason(mb_valid))
    h.assert_eq[String](mb_valid, _CoordSignals.wire_reject_reason(mb_valid)?)
    let over = String.from_array(recover val Array[U8].init('a', 5000) end)
    let clamped = _CoordSignals.wire_reject_reason(over)?
    h.assert_eq[USize](4096, clamped.size())
    h.assert_true(_CoordSignals.valid_reject_reason(clamped))

    let prefix_utf8 = recover iso Array[U8](4097) end
    var i: USize = 0
    while i < 4094 do
      prefix_utf8.push('a')
      i = i + 1
    end
    prefix_utf8.push(0xe2)
    prefix_utf8.push(0x82)
    prefix_utf8.push(0xac)
    let mb_clamped =
      _CoordSignals.wire_reject_reason(String.from_array(consume prefix_utf8))?
    h.assert_eq[USize](4094, mb_clamped.size())
    h.assert_true(_CoordSignals.valid_reject_reason(mb_clamped))

    let mb_mixed =
      String.from_array(
        [ 0xc3; 0xa9; 0x0a; 0x7f; 0xc2; 0x85; 0xe2; 0x80; 0xa8
          0xe2; 0x80; 0xae; 0xe2; 0x82; 0xac ])
    let mb_clean = _CoordSignals.wire_reject_reason(mb_mixed)?
    h.assert_eq[String](
      String.from_array(
        [0xc3; 0xa9; ' '; ' '; ' '; ' '; ' '; 0xe2; 0x82; 0xac]),
      mb_clean)
    h.assert_true(_CoordSignals.valid_reject_reason(mb_clean))

    let cleaned = _CoordSignals.wire_reject_reason("a\nb\x1b[31mc")?
    h.assert_eq[String]("a b [31mc", cleaned)
    let bad_utf8 =
      _CoordSignals.wire_reject_reason(
        String.from_array([0x41; 0xff; 0x0a; 0x7f]))?
    h.assert_eq[String]("A?  ", bad_utf8)
    let bad_over = recover iso Array[U8](4200) end
    bad_over.push(0xff)
    var k: USize = 1
    while k < 4200 do
      bad_over.push('z')
      k = k + 1
    end
    let bad_clamped =
      _CoordSignals.wire_reject_reason(String.from_array(consume bad_over))?
    h.assert_eq[USize](4096, bad_clamped.size())
    h.assert_true(_CoordSignals.valid_reject_reason(bad_clamped))

    let byte_gen =
      recover
        pt.Generators.byte_string(
          pt.Generators.frequency[U8](
            [ (3, pt.Generators.u8(0x20, 0x7e))
              (1, pt.Generators.u8(0x00, 0x1f))
              (1, pt.Generators.u8(0x7f, 0xff)) ]),
          1,
          4200)
      end
    h.for_all[String](consume byte_gen)(
      {(raw_reason, check) ? =>
        let wire = _CoordSignals.wire_reject_reason(raw_reason)?
        check.assert_true(_CoordSignals.valid_reject_reason(wire))
        if _CoordSignals.valid_reject_reason(raw_reason) then
          check.assert_eq[String](raw_reason, wire)
        end
        let enc = _CoordSignals.encode(_CoordReject(wire), job)?
        let dec =
          _CoordSignals.decode(_CoordApp.strip_prefix(enc)?, job)?
            as _CoordReject
        check.assert_eq[String](wire, dec.reason)
      })?

  fun _test_invalid_encodes_and_decodes(
    h: pt.TestHelper,
    job: _CoordinatedJob,
    other_job: _CoordinatedJob,
    cid: _Bytes,
    dig: _Bytes,
    sd: _Bytes)
  =>
    let zero_cid: _Bytes = recover val Array[U8].init(0, 16) end
    let short_cid: _Bytes = recover val Array[U8].init(1, 15) end
    let short_dig: _Bytes = recover val Array[U8].init(1, 31) end
    let bad_ctrls: Array[_CoordControl] =
      [ _CoordReady(0)
        _CoordStarted(0)
        _CoordBusy(0, 1)
        _CoordCredit(0, 1)
        _CoordCredit(1, 0)
        _CoordEnd(0, 0, 0)
        _CoordDrained(0, 0, 0)
        _CoordConfirm(0, 0, 0)
        _CoordPrepare(0, 1, 1)
        _CoordPrepare(1, 0, 1)
        _CoordPrepare(1, 1, 0)
        _CoordPrepared(0, 1, dig)
        _CoordPrepared(1, 0, dig)
        _CoordPrepared(1, 1, short_dig)
        _CoordCommit(0, 1)
        _CoordCommit(1, 0)
        _CoordCommitted(0, 1)
        _CoordCommitted(1, 0)
        _CoordHello(
          _ListenerDiskState(
            _EpochRecord(_CoordConnectorRole, cid, 1, 0, sd), None, None))
        _CoordHello(
          _ListenerDiskState(
            _EpochRecord(_CoordListenerRole, zero_cid, 1, 0, sd), None, None))
        _CoordHello(
          _ListenerDiskState(
            _EpochRecord(_CoordListenerRole, cid, 1, 1, sd), None, None))
        _CoordHello(
          _ListenerDiskState(
            None, _ImageMeta(0, 1, 1, _DigestBytes.zero()), None))
        _CoordHello(
          _ListenerDiskState(
            None, None, _ImageMeta(1, 1, 1, dig)))
        _CoordRecover(_RecoverMsg(zero_cid, 1, _ActionFresh))
        _CoordRecover(_RecoverMsg(short_cid, 1, _ActionFresh))
        _CoordRecover(_RecoverMsg(cid, 0, _ActionFresh))
        _CoordRecover(_RecoverMsg(cid, 2, _ActionRestoreCurrent(0, 1, 1, dig)))
        _CoordRecover(_RecoverMsg(cid, 2, _ActionRestoreCurrent(1, 0, 1, dig)))
        _CoordRecover(_RecoverMsg(cid, 2, _ActionRestoreCurrent(1, 1, 0, dig)))
        _CoordRecover(_RecoverMsg(cid, 2, _ActionRestoreCurrent(1, 1, 2, dig)))
        _CoordRecover(
          _RecoverMsg(cid, 2, _ActionRestoreCurrent(1, 1, 1, short_dig)))
        _CoordRecover(
          _RecoverMsg(
            cid, 2, _ActionDiscardPreparedAndRestoreCurrent(0, 1, 1, dig)))
        _CoordRecover(
          _RecoverMsg(
            cid, 2, _ActionDiscardPreparedAndRestoreCurrent(1, 1, 2, dig)))
        _CoordRecover(
          _RecoverMsg(cid, 2, _ActionRollForwardPrepared(1, 0, 1, dig)))
        _CoordRecover(
          _RecoverMsg(cid, 2, _ActionRollForwardPrepared(1, 1, 1, short_dig))) ]
    for bad in bad_ctrls.values() do
      h.assert_error({()? => _CoordSignals.encode(bad, job)? })
    end

    let bad_ep_len =
      (_RawPack .> push(0x93) .> bin(cid) .> uint(1) .> uint(0)).done()
    let bad_ep_zero_ep = (_RawPack .> push(0x92) .> bin(cid) .> uint(0)).done()
    let bad_ep_zero_cid =
      (_RawPack .> push(0x92) .> bin(zero_cid) .> uint(1)).done()
    let bad_ep_short_cid =
      (_RawPack .> push(0x92) .> bin(short_cid) .> uint(1)).done()

    let bad_raw: Array[_Bytes] =
      [ []
        [0x93; 1; 3; 1]
        [0x93; 3; 3; 1]
        [0x93; 2; 0; 1]
        [0x93; 2; 16; 1]
        [0x96; 2; 1; 1; 1; 0xc0; 0xc4; 0]
        [0x93; 2; 3; 0]
        [0x93; 2; 4; 0]
        [0x94; 2; 5; 0; 1]
        [0x94; 2; 6; 0; 1]
        [0x94; 2; 6; 1; 0]
        [0x95; 2; 7; 0; 0; 0]
        [0x95; 2; 8; 0; 0; 0]
        [0x95; 2; 9; 0; 0; 0]
        [0x93; 2; 11; 0xc4; 0]
        [0x95; 2; 12; 0; 1; 1]
        [0x95; 2; 12; 1; 0; 1]
        [0x95; 2; 12; 1; 1; 0]
        [0x95; 2; 13; 0; 1; 0xc4; 32]
        [0x94; 2; 14; 0; 1]
        [0x94; 2; 14; 1; 0]
        [0x94; 2; 15; 0; 1]
        [0x94; 2; 15; 1; 0]
        _raw_prepared(0, 1, dig)
        _raw_prepared(1, 0, dig)
        _raw_prepared(1, 1, short_dig)
        _raw_recover_fresh(cid, 1, 0)
        _raw_recover_fresh(cid, 1, 3)
        _raw_recover_fresh(zero_cid, 1, 1)
        _raw_recover_fresh(short_cid, 1, 1)
        _raw_recover_fresh(cid, 0, 1)
        _raw_recover_restore(cid, 2, 1, 1, 1, 1, dig)
        _raw_recover_restore(cid, 2, 2, 1, 1, 1, dig)
        _raw_recover_restore(cid, 2, 6, 1, 1, 1, dig)
        _raw_recover_restore(cid, 2, 3, 1, 1, 2, dig)
        _raw_recover_restore(cid, 2, 3, 1, 1, 3, dig)
        _raw_recover_restore(zero_cid, 2, 3, 1, 1, 1, dig)
        _raw_recover_restore(cid, 2, 3, 1, 1, 1, short_dig)
        _raw_hello("", [0xc0], [0xc0], [0xc0])
        _raw_hello(
          String.from_array(
            recover val Array[U8].init('d', _Limits.description() + 1) end),
          [0xc0],
          [0xc0],
          [0xc0])
        _raw_hello(job.wire_description, bad_ep_len, [0xc0], [0xc0])
        _raw_hello(job.wire_description, bad_ep_zero_ep, [0xc0], [0xc0])
        _raw_hello(job.wire_description, bad_ep_zero_cid, [0xc0], [0xc0])
        _raw_hello(job.wire_description, bad_ep_short_cid, [0xc0], [0xc0])
        _raw_hello(job.wire_description, [0xc0], [0x93; 0; 1; 1], [0xc0])
        _raw_hello(job.wire_description, [0xc0], [0x93; 1; 0; 1], [0xc0])
        _raw_hello(job.wire_description, [0xc0], [0x93; 1; 1; 0], [0xc0])
        _raw_hello(job.wire_description, [0xc0], [0xc0], [0x92; 1; 1])
        _raw_hello(job.wire_description, [0xc0], [0xc0], [0x93; 1; 0; 1])
        _raw_hello(job.wire_description, [0xc0], [0xc0], [0x93; 1; 1; 0]) ]
    for raw in bad_raw.values() do
      _assert_decode_err(h, job, raw)
    end
    let bad_mismatch_hello =
      _raw_hello(other_job.wire_description, [0xc0], [0x93; 0; 1; 1], [0xc0])
    _assert_decode_err(h, job, bad_mismatch_hello)

    let over: _Bytes = recover val Array[U8].init(0, _Wire.limit_v2() + 1) end
    _assert_decode_err(h, job, over)

  fun _test_reused_reader_and_boundaries(
    h: pt.TestHelper,
    job: _CoordinatedJob,
    ep_val: U64,
    pos_val: U64)
    ?
  =>
    let reader = m.ZeroCopyReader
    let tx = _Transfer.for_epoch(ep_val)?
    let data_body =
      _CoordApp.strip_prefix(
        tx([as ByteSeq: "payload"], pos_val, "k") as Array[ByteSeq] val)?
    h.assert_true(_CoordSignals.decode(data_body, job, reader)? is _CoordData)
    h.assert_eq[USize](0, reader.size())
    try
      _CoordSignals.decode([0x93; 2; 3; 0], job, reader)?
      h.fail("invalid frame accepted on reused reader")
    end
    h.assert_eq[USize](0, reader.size())
    let ok_raw =
      _CoordApp.strip_prefix(
        _CoordSignals.encode(_CoordCredit(ep_val, 9), job)?)?
    let dec = _CoordSignals.decode(ok_raw, job, reader)? as _CoordCredit
    h.assert_eq[U64](ep_val, dec.epoch)
    h.assert_eq[U64](9, dec.sequence)
    h.assert_eq[USize](0, reader.size())

    let boundaries: Array[U64] val =
      [ 1; 127; 128; 255; 256; 65_535; 65_536
        U32.max_value().u64(); U32.max_value().u64() + 1; U64.max_value() ]
    let u64_gen =
      recover
        pt.Generators.frequency[U64](
          [ (3, pt.Generators.one_of[U64](boundaries))
            (1, pt.Generators.u64(1, U64.max_value())) ])
      end
    let u64_gen2 =
      recover
        pt.Generators.frequency[U64](
          [ (3, pt.Generators.one_of[U64](boundaries))
            (1, pt.Generators.u64(1, U64.max_value())) ])
      end
    let rlen_gen =
      recover
        pt.Generators.one_of[USize]([1; 31; 32; 255; 256; 4096])
      end
    let pair_gen =
      recover
        pt.Generators.zip2[U64, USize](consume u64_gen2, consume rlen_gen)
      end
    h.for_all[(U64, (U64, USize))](
      recover
        pt.Generators.zip2[U64, (U64, USize)](
          consume u64_gen, consume pair_gen)
      end)(
      {(item, check) ? =>
        (let a, (let b, let rlen)) = item
        let c_enc = _CoordSignals.encode(_CoordCredit(a, b), job)?
        check.assert_eq[USize](1, c_enc.size())
        let c_dec =
          _CoordSignals.decode(_CoordApp.strip_prefix(c_enc)?, job)?
            as _CoordCredit
        check.assert_eq[U64](a, c_dec.epoch)
        check.assert_eq[U64](b, c_dec.sequence)

        let b_enc = _CoordSignals.encode(_CoordBusy(a, b), job)?
        check.assert_eq[USize](1, b_enc.size())
        let b_dec =
          _CoordSignals.decode(_CoordApp.strip_prefix(b_enc)?, job)?
            as _CoordBusy
        check.assert_eq[U64](a, b_dec.epoch)
        check.assert_eq[U64](b, b_dec.sequence)

        let p_enc = _CoordSignals.encode(_CoordPrepare(a, b, a), job)?
        let p_dec =
          _CoordSignals.decode(_CoordApp.strip_prefix(p_enc)?, job)?
            as _CoordPrepare
        check.assert_eq[U64](a, p_dec.epoch)
        check.assert_eq[U64](b, p_dec.cp_id)
        check.assert_eq[U64](a, p_dec.position)

        let rstr = String.from_array(recover val Array[U8].init('x', rlen) end)
        let r_enc = _CoordSignals.encode(_CoordReject(rstr), job)?
        let r_dec =
          _CoordSignals.decode(_CoordApp.strip_prefix(r_enc)?, job)?
            as _CoordReject
        check.assert_eq[String](rstr, r_dec.reason)
      })?

  fun _raw_reject(reason: String): _Bytes =>
    (_RawPack .> push(0x93) .> push(2) .> push(11) .> bin(reason.array()))
      .done()

  fun _raw_prepared(ep: U64, cp_id: U64, dig: _Bytes): _Bytes =>
    (_RawPack
      .> push(0x95)
      .> push(2)
      .> push(13)
      .> uint(ep)
      .> uint(cp_id)
      .> bin(dig))
      .done()

  fun _raw_recover_fresh(cid: _Bytes, ep: U64, tag': U64): _Bytes =>
    (_RawPack
      .> push(0x95)
      .> push(2)
      .> push(10)
      .> bin(cid)
      .> uint(ep)
      .> uint(tag'))
      .done()

  fun _raw_recover_restore(
    cid: _Bytes,
    ep: U64,
    tag': U64,
    cp_id: U64,
    pos: U64,
    commit_ep: U64,
    dig: _Bytes)
    : _Bytes
  =>
    (_RawPack
      .> push(0x99)
      .> push(2)
      .> push(10)
      .> bin(cid)
      .> uint(ep)
      .> uint(tag')
      .> uint(cp_id)
      .> uint(pos)
      .> uint(commit_ep)
      .> bin(dig))
      .done()

  fun _raw_hello(
    desc: String,
    ep_raw: _Bytes,
    cur_raw: _Bytes,
    prep_raw: _Bytes)
    : _Bytes
  =>
    (_RawPack
      .> push(0x96)
      .> push(2)
      .> push(2)
      .> bin(desc.array())
      .> raw(ep_raw)
      .> raw(cur_raw)
      .> raw(prep_raw))
      .done()

  fun _assert_decode_err(
    h: pt.TestHelper,
    job: _CoordinatedJob,
    raw: _Bytes)
  =>
    try
      _CoordSignals.decode(raw, job)?
      h.fail("accepted invalid v2 control of size " + raw.size().string())
    end

  fun _assert_invalid_variants(
    h: pt.TestHelper,
    job: _CoordinatedJob,
    raw: _Bytes)
    ?
  =>
    var i: USize = 0
    while i < raw.size() do
      if (i < 16) or (i > (raw.size() - 8)) then
        _assert_decode_err(h, job, raw.trim(0, i))
      end
      i = i + 1
    end
    _assert_decode_err(h, job, _Join([raw; [as U8: 0]]))
    let bumped = raw.clone()
    bumped(0)? = bumped(0)? + 1
    _assert_decode_err(h, job, consume bumped)

  fun _assert_action_eq(
    h: pt.TestHelper,
    exp: _RecoveryAction,
    act: _RecoveryAction)
    ?
  =>
    match (exp, act)
    | (_ActionFresh, _ActionFresh) => None
    | (_ActionDiscardPreparedAndFresh, _ActionDiscardPreparedAndFresh) => None
    | (let e: _ActionRestoreCurrent, let a: _ActionRestoreCurrent) =>
      _assert_target_eq(
        h,
        e.cp_id,
        e.position,
        e.commit_epoch,
        e.expected_listener_digest,
        a.cp_id,
        a.position,
        a.commit_epoch,
        a.expected_listener_digest)
    | ( let e: _ActionDiscardPreparedAndRestoreCurrent
      , let a: _ActionDiscardPreparedAndRestoreCurrent ) =>
      _assert_target_eq(
        h,
        e.cp_id,
        e.position,
        e.commit_epoch,
        e.expected_listener_digest,
        a.cp_id,
        a.position,
        a.commit_epoch,
        a.expected_listener_digest)
    | (let e: _ActionRollForwardPrepared, let a: _ActionRollForwardPrepared) =>
      _assert_target_eq(
        h,
        e.cp_id,
        e.position,
        e.commit_epoch,
        e.expected_listener_digest,
        a.cp_id,
        a.position,
        a.commit_epoch,
        a.expected_listener_digest)
    else error
    end

  fun _assert_target_eq(
    h: pt.TestHelper,
    e_cp: U64,
    e_pos: U64,
    e_ce: U64,
    e_dig: _Bytes,
    a_cp: U64,
    a_pos: U64,
    a_ce: U64,
    a_dig: _Bytes)
  =>
    h.assert_eq[U64](e_cp, a_cp)
    h.assert_eq[U64](e_pos, a_pos)
    h.assert_eq[U64](e_ce, a_ce)
    h.assert_true(_DigestBytes.equal(e_dig, a_dig))

  fun _assert_disk_eq(
    h: pt.TestHelper,
    exp: _ListenerDiskState,
    act: _ListenerDiskState)
    ?
  =>
    match (exp.epoch, act.epoch)
    | (None, None) => None
    | (let e: _EpochRecord, let a: _EpochRecord) =>
      h.assert_eq[U64](e.epoch, a.epoch)
      h.assert_eq[U64](0, a.min_peer_epoch)
      h.assert_true(_DigestBytes.equal(e.cluster_id, a.cluster_id))
    else error
    end
    _assert_meta_opt_eq(h, exp.current, act.current)?
    _assert_meta_opt_eq(h, exp.prepared, act.prepared)?

  fun _assert_meta_opt_eq(
    h: pt.TestHelper,
    exp: (_ImageMeta | None),
    act: (_ImageMeta | None))
    ?
  =>
    match (exp, act)
    | (None, None) => None
    | (let e: _ImageMeta, let a: _ImageMeta) =>
      h.assert_true(e.matches(a))
    else error
    end

  fun _assert_ctrl_eq(
    h: pt.TestHelper,
    exp: _CoordControl,
    act: _CoordMessage)
    ?
  =>
    match (exp, act)
    | (let e: _CoordReady, let a: _CoordReady) =>
      h.assert_eq[U64](e.epoch, a.epoch)
    | (let e: _CoordStarted, let a: _CoordStarted) =>
      h.assert_eq[U64](e.epoch, a.epoch)
    | (let e: _CoordBusy, let a: _CoordBusy) =>
      h.assert_eq[U64](e.epoch, a.epoch)
      h.assert_eq[U64](e.sequence, a.sequence)
    | (let e: _CoordCredit, let a: _CoordCredit) =>
      h.assert_eq[U64](e.epoch, a.epoch)
      h.assert_eq[U64](e.sequence, a.sequence)
    | (let e: _CoordEnd, let a: _CoordEnd) =>
      h.assert_eq[U64](e.epoch, a.epoch)
      h.assert_eq[U64](e.sequence, a.sequence)
      h.assert_eq[U64](e.count, a.count)
    | (let e: _CoordDrained, let a: _CoordDrained) =>
      h.assert_eq[U64](e.epoch, a.epoch)
      h.assert_eq[U64](e.sequence, a.sequence)
      h.assert_eq[U64](e.count, a.count)
    | (let e: _CoordConfirm, let a: _CoordConfirm) =>
      h.assert_eq[U64](e.epoch, a.epoch)
      h.assert_eq[U64](e.sequence, a.sequence)
      h.assert_eq[U64](e.count, a.count)
    | (let e: _CoordReject, let a: _CoordReject) =>
      h.assert_eq[String](e.reason, a.reason)
    | (let e: _CoordPrepare, let a: _CoordPrepare) =>
      h.assert_eq[U64](e.epoch, a.epoch)
      h.assert_eq[U64](e.cp_id, a.cp_id)
      h.assert_eq[U64](e.position, a.position)
    | (let e: _CoordPrepared, let a: _CoordPrepared) =>
      h.assert_eq[U64](e.epoch, a.epoch)
      h.assert_eq[U64](e.cp_id, a.cp_id)
      h.assert_true(_DigestBytes.equal(e.digest, a.digest))
    | (let e: _CoordCommit, let a: _CoordCommit) =>
      h.assert_eq[U64](e.epoch, a.epoch)
      h.assert_eq[U64](e.cp_id, a.cp_id)
    | (let e: _CoordCommitted, let a: _CoordCommitted) =>
      h.assert_eq[U64](e.epoch, a.epoch)
      h.assert_eq[U64](e.cp_id, a.cp_id)
    else error
    end

class \nodoc\ _RawPack
  var _buf: Array[U8] iso = recover iso Array[U8](64) end

  fun ref push(b: U8) => _buf.push(b)

  fun ref raw(bytes: _Bytes) =>
    _buf.copy_from(bytes, 0, _buf.size(), bytes.size())

  fun ref uint(v: U64) =>
    if v <= 0x7f then
      _buf.push(v.u8())
    elseif v <= 0xff then
      _buf.push(0xcc)
      _buf.push(v.u8())
    elseif v <= 0xffff then
      _buf.push(0xcd)
      _buf.push((v >> 8).u8())
      _buf.push(v.u8())
    else
      if v > U32.max_value().u64() then
        _buf.push(0xcf)
        _buf.push((v >> 56).u8())
        _buf.push((v >> 48).u8())
        _buf.push((v >> 40).u8())
        _buf.push((v >> 32).u8())
      else
        _buf.push(0xce)
      end
      _buf.push((v >> 24).u8())
      _buf.push((v >> 16).u8())
      _buf.push((v >> 8).u8())
      _buf.push(v.u8())
    end

  fun ref bin(bytes: _Bytes) =>
    let n = bytes.size()
    if n <= 0xff then
      _buf.push(0xc4)
      _buf.push(n.u8())
    elseif n <= 0xffff then
      _buf.push(0xc5)
      _buf.push((n >> 8).u8())
      _buf.push(n.u8())
    else
      _buf.push(0xc6)
      _buf.push((n >> 24).u8())
      _buf.push((n >> 16).u8())
      _buf.push((n >> 8).u8())
      _buf.push(n.u8())
    end
    _buf.copy_from(bytes, 0, _buf.size(), bytes.size())

  fun ref done(): _Bytes => _buf = recover iso Array[U8] end

class \nodoc\ _V1DrainPeer is _Peer[_Message]
  embed link: _Link[_Control, _Message]
  embed replies: _Replies
  var failure: (String | None) = None
  var data_seen: USize = 0
  var end_seen: USize = 0
  var started_seen: USize = 0

  new create(job: _PlainJob) =>
    replies = _Replies(true, _Signals._merged(job))
    link = _Link[_Control, _Message](_V1LinkCodec(job), _WatchStub)

  fun readable(): Bool => replies.readable()
  fun defer_drain(): Bool => replies.defer_drain()

  fun ref received(message: _Message, bytes: _Bytes) ? =>
    match replies.received(message)?
    | _Data => data_seen = data_seen + 1
    | _End => end_seen = end_seen + 1
    | _Started => started_seen = started_seen + 1
    end

  fun ref sent() =>
    match replies.sent()
    | _Started => started_seen = started_seen + 1
    end

  fun ref fail(reason: String) =>
    failure = reason
    link.finish()

  fun ref feed(bytes: _Bytes) =>
    link.receive(recover iso bytes.clone() end, this)

class \nodoc\ _V2DrainPeer is _Peer[_CoordMessage]
  embed link: _Link[_CoordControl, _CoordMessage]
  embed replies: _CoordReplies = _CoordReplies(false)
  var failure: (String | None) = None
  var data_seen: USize = 0
  var prepare_seen: USize = 0
  var end_seen: USize = 0
  var started_seen: USize = 0

  new create(job: _CoordinatedJob) =>
    link =
      _Link[_CoordControl, _CoordMessage](_CoordLinkCodec(job), _WatchStub)

  fun readable(): Bool => replies.readable()
  fun defer_drain(): Bool => replies.defer_drain()

  fun ref received(message: _CoordMessage, bytes: _Bytes) ? =>
    match replies.received(message)?
    | _CoordData => data_seen = data_seen + 1
    | let _: _CoordRepPrepare => prepare_seen = prepare_seen + 1
    | _CoordRepEnd => end_seen = end_seen + 1
    | _CoordRepStarted => started_seen = started_seen + 1
    end

  fun ref sent() =>
    try
      match replies.sent()?
      | _CoordRepStarted => started_seen = started_seen + 1
      end
    else
      fail("peer / unexpected completion")
    end

  fun ref fail(reason: String) =>
    failure = reason
    link.finish()

  fun ref feed(bytes: _Bytes) =>
    link.receive(recover iso bytes.clone() end, this)

class \nodoc\ _V2ConnectorDrainPeer is _Peer[_CoordMessage]
  embed link: _Link[_CoordControl, _CoordMessage]
  embed requests: _CoordRequests = _CoordRequests
  var failure: (String | None) = None
  var silence_seen: USize = 0
  var open_input_seen: USize = 0

  new create(job: _CoordinatedJob) =>
    link =
      _Link[_CoordControl, _CoordMessage](_CoordLinkCodec(job), _WatchStub)

  fun readable(): Bool => requests.readable()
  fun defer_drain(): Bool => false

  fun ref received(message: _CoordMessage, bytes: _Bytes) ? =>
    match requests.received(message)?
    | _CoordReqSilence => silence_seen = silence_seen + 1
    | _CoordReqOpenInput => open_input_seen = open_input_seen + 1
    end

  fun ref sent() =>
    try
      match requests.sent()?
      | _CoordReqSilence => silence_seen = silence_seen + 1
      | _CoordReqOpenInput => open_input_seen = open_input_seen + 1
      end
    else
      fail("peer / unexpected completion")
    end

  fun ref fail(reason: String) =>
    failure = reason
    link.finish()

  fun ref feed(bytes: _Bytes) =>
    link.receive(recover iso bytes.clone() end, this)

class \nodoc\ _CoordRefusedSender is _Sender
  let _link: _Link[_CoordControl, _CoordMessage]
  var last: _Bytes = []

  new create(link: _Link[_CoordControl, _CoordMessage]) => _link = link

  fun ref send(data: Array[ByteSeq] val): net.SendResult =>
    last = _Join(data)
    net.SendErrorNotWriteable

  fun ref arm(): Bool => _link.arm()
  fun ref cancel() => _link.cancel()

class \nodoc\ _ScriptedWrite is _WriteStatus
  var _idle: Bool
  var _refused: Bool

  new create(idle': Bool = true, refused': Bool = false) =>
    _idle = idle'
    _refused = refused'

  fun idle(): Bool => _idle
  fun refused(): Bool => _refused

class \nodoc\ iso _TestCoordLinkDrain is pt.UnitTest
  fun name(): String => "coord/link-drain"

  fun apply(h: pt.TestHelper) ? =>
    let v1_job = _CodecApp[String]("x")._job("A", "1") as _Job
    let v1_started = _Join(_Signals.encode(_Started, v1_job)?)
    let v1_data = _Join(_Transfer.apply(["a"], 1) as Array[ByteSeq] val)
    let v1_end = _Join(_Signals.encode((_End, U64(0), U64(0)), v1_job)?)

    let p1 = _v1_at_wait_start(h, v1_job)?
    p1.feed(_Join([v1_started; v1_data]))
    h.assert_true(p1.failure is None)
    h.assert_true(p1.defer_drain())
    h.assert_eq[USize](0, p1.started_seen)
    h.assert_eq[USize](0, p1.data_seen)
    p1.link.sent_id(1, p1)
    h.assert_true(p1.failure is None)
    h.assert_eq[USize](1, p1.started_seen)
    h.assert_eq[USize](1, p1.data_seen)
    p1.link.finish()

    let p1e = _v1_at_wait_start(h, v1_job)?
    p1e.feed(_Join([v1_started; v1_end]))
    h.assert_true(p1e.failure is None)
    p1e.link.sent_id(1, p1e)
    h.assert_true(p1e.failure is None)
    h.assert_eq[USize](1, p1e.end_seen)
    p1e.link.finish()

    let app = _CoordApp.two_keyed()
    let v2_job = app._coordinated_job("App", "rev/1", 4, 3) as _CoordinatedJob
    let cid: _Bytes = recover val Array[U8].init(0x11, 16) end
    let v2_started = _Join(_CoordSignals.encode(_CoordStarted(1), v2_job)?)
    let tx1 = _Transfer.for_epoch(1)?
    let v2_data1 = _Join(tx1([as ByteSeq: "a"], 1) as Array[ByteSeq] val)
    let v2_data2 = _Join(tx1([as ByteSeq: "b"], 2) as Array[ByteSeq] val)
    let v2_prep = _Join(_CoordSignals.encode(_CoordPrepare(1, 1, 1), v2_job)?)
    let v2_end = _Join(_CoordSignals.encode(_CoordEnd(1, 0, 0), v2_job)?)

    let p2d = _v2_at_wait_start(h, v2_job, cid)?
    p2d.feed(_Join([v2_started; v2_data1]))
    h.assert_true(p2d.failure is None)
    h.assert_true(p2d.defer_drain())
    h.assert_eq[USize](0, p2d.data_seen)
    p2d.link.sent_id(1, p2d)
    h.assert_true(p2d.failure is None)
    h.assert_eq[USize](1, p2d.started_seen)
    h.assert_eq[USize](1, p2d.data_seen)
    p2d.link.finish()

    let p2p = _v2_at_wait_start(h, v2_job, cid)?
    p2p.feed(_Join([v2_started; v2_prep]))
    h.assert_true(p2p.failure is None)
    p2p.link.sent_id(1, p2p)
    h.assert_true(p2p.failure is None)
    h.assert_eq[USize](1, p2p.prepare_seen)
    p2p.link.finish()

    let p2e = _v2_at_wait_start(h, v2_job, cid)?
    p2e.feed(_Join([v2_started; v2_end]))
    h.assert_true(p2e.failure is None)
    p2e.link.sent_id(1, p2e)
    h.assert_true(p2e.failure is None)
    h.assert_eq[USize](1, p2e.end_seen)
    p2e.link.finish()

    let p2part = _v2_at_wait_start(h, v2_job, cid)?
    p2part.feed(_Join([v2_started; v2_end.trim(0, 2)]))
    h.assert_true(p2part.failure is None)
    h.assert_false(p2part.link.partial.active())
    p2part.link.sent_id(1, p2part)
    h.assert_true(p2part.failure is None)
    h.assert_true(p2part.link.partial.active())
    p2part.feed(v2_end.trim(2))
    h.assert_true(p2part.failure is None)
    h.assert_false(p2part.link.partial.active())
    h.assert_eq[USize](1, p2part.end_seen)
    p2part.link.finish()

    let p2exact = _v2_at_wait_start(h, v2_job, cid)?
    let exact_pad: _Bytes =
      recover val Array[U8].init(0x55, _Wire.limit_v2() + 4) end
    p2exact.feed(_Join([v2_started; exact_pad]))
    h.assert_true(p2exact.failure is None)
    h.assert_true(p2exact.defer_drain())
    p2exact.feed([as U8: 0x55])
    h.assert_eq[String]("peer / invalid frame", p2exact.failure as String)
    p2exact.link.finish()

    let p2ov = _v2_at_wait_start(h, v2_job, cid)?
    let big_pad: _Bytes =
      recover val Array[U8].init(0x55, _Wire.limit_v2() + 5) end
    p2ov.feed(_Join([v2_started; big_pad]))
    h.assert_eq[String]("peer / invalid frame", p2ov.failure as String)
    p2ov.link.finish()

    let p2two = _v2_at_wait_start(h, v2_job, cid)?
    p2two.feed(_Join([v2_started; v2_data1; v2_data2]))
    h.assert_true(p2two.failure is None)
    p2two.link.sent_id(1, p2two)
    h.assert_eq[String]("peer / unexpected message", p2two.failure as String)
    h.assert_eq[USize](0, p2two.data_seen)
    p2two.link.finish()

    let p2bad = _V2DrainPeer(v2_job)
    let rec_raw =
      _Join(_CoordSignals.encode(
        _CoordRecover(_RecoverMsg(cid, 1, _ActionFresh)), v2_job)?)
    p2bad.feed(_Join([rec_raw; v2_end]))
    h.assert_eq[String]("peer / unexpected message", p2bad.failure as String)
    p2bad.link.finish()

    let p2hb = _V2DrainPeer(v2_job)
    let blocked = _CoordRefusedSender(p2hb.link)
    let busy_raw = _CoordSignals.encode(_CoordBusy(1, 0), v2_job)?
    h.assert_true(p2hb.link.output.offer(busy_raw, blocked))
    let orig_timer = p2hb.link.write_timer.current as time.Timer tag
    let rep_dig: _Bytes = recover val Array[U8].init(0x99, 32) end
    let rep_ctrl = _CoordPrepared(1, 1, rep_dig)
    p2hb.link.replace_heartbeat(rep_ctrl)?
    h.assert_true(p2hb.link.output.flush(blocked))
    h.assert_array_eq[U8](
      _Join(_CoordSignals.encode(rep_ctrl, v2_job)?), blocked.last)
    h.assert_true(p2hb.link.write_timer.current is orig_timer)
    p2hb.link.finish()

    _test_connector_link_drain(h, v2_job, cid)?

  fun _test_connector_link_drain(
    h: pt.TestHelper,
    v2_job: _CoordinatedJob,
    cid: _Bytes)
    ?
  =>
    let busy_ep1 = _Join(_CoordSignals.encode(_CoordBusy(1, 0), v2_job)?)
    let ready_ep1 = _Join(_CoordSignals.encode(_CoordReady(1), v2_job)?)

    let pc = _v2_conn_at_wait_ready(h, v2_job, cid)?
    pc.feed(_Join([busy_ep1; ready_ep1]))
    h.assert_true(pc.failure is None)
    h.assert_eq[USize](1, pc.silence_seen)
    h.assert_eq[USize](0, pc.open_input_seen)
    pc.link.sent_id(1, pc)
    h.assert_true(pc.failure is None)
    h.assert_eq[USize](1, pc.open_input_seen)
    pc.link.finish()

    let pc_bad = _v2_conn_at_wait_ready(h, v2_job, cid)?
    pc_bad.feed(_Join([ready_ep1; [as U8: 0]]))
    h.assert_eq[String]("peer / unexpected message", pc_bad.failure as String)
    pc_bad.link.finish()

    let pc_hb = _V2ConnectorDrainPeer(v2_job)
    let blocked = _CoordRefusedSender(pc_hb.link)
    let busy0 = _CoordSignals.encode(_CoordBusy(0, 0), v2_job)?
    h.assert_true(pc_hb.link.output.offer(busy0, blocked))
    let orig_timer = pc_hb.link.write_timer.current as time.Timer tag
    let rec_ctrl = _CoordRecover(_RecoverMsg(cid, 1, _ActionFresh))
    pc_hb.link.replace_heartbeat(rec_ctrl)?
    h.assert_true(pc_hb.link.output.flush(blocked))
    h.assert_array_eq[U8](
      _Join(_CoordSignals.encode(rec_ctrl, v2_job)?), blocked.last)
    h.assert_true(pc_hb.link.write_timer.current is orig_timer)
    pc_hb.link.finish()

  fun _v1_at_wait_start(h: pt.TestHelper, job: _Job): _V1DrainPeer ? =>
    let p = _V1DrainPeer(job)
    h.assert_true(p.replies.sent() is None)
    h.assert_true(p.replies.received(_Hello)? is _OpenSink)
    h.assert_true(p.replies.connected()? is _Ready)
    p.link.output.accepted(1)
    p

  fun _v2_at_wait_start(
    h: pt.TestHelper,
    job: _CoordinatedJob,
    cid: _Bytes)
    : _V2DrainPeer ?
  =>
    let p = _V2DrainPeer(job)
    h.assert_true(p.replies.sent()? is _CoordRepSilence)
    let msg = _RecoverMsg(cid, 1, _ActionFresh)
    p.replies.received(_CoordRecover(msg))? as _CoordRepValidate
    p.replies.start_recovery()?
    h.assert_true(p.replies.restored()? is _CoordRepOpenSink)
    let w = _ScriptedWrite(true, false)
    p.replies.connected(w)? as _CoordRepSend
    p.link.output.accepted(1)
    p.replies.accepted()
    p

  fun _v2_conn_at_wait_ready(
    h: pt.TestHelper,
    job: _CoordinatedJob,
    cid: _Bytes)
    : _V2ConnectorDrainPeer ?
  =>
    let p = _V2ConnectorDrainPeer(job)
    let fresh_l = _ListenerDiskState(None, None, None)
    p.requests.received(_CoordHello(fresh_l))? as _CoordReqPlan
    let w = _ScriptedWrite(true, false)
    p.requests.plan_ready(_RecoverMsg(cid, 1, _ActionFresh), w)?
      as _CoordReqSend
    p.link.output.accepted(1)
    p.requests.accepted()
    p

class \nodoc\ iso _TestCoordStateMachines is pt.UnitTest
  fun name(): String => "coord/state-machines"

  fun apply(h: pt.TestHelper) ? =>
    _test_counts_base_frame(h)?
    _test_requests_reject_and_handshake(h)?
    _test_requests_2pc_and_shutdown(h)?
    _test_replies_reject_and_handshake(h)?
    _test_replies_2pc_and_shutdown(h)?

  fun _test_counts_base_frame(h: pt.TestHelper) ? =>
    let strict = _Counts(true, 10)
    h.assert_eq[U64](10, strict.base_frame())
    h.assert_eq[U64](10, strict.last_frame())
    h.assert_true(strict.valid(0, 10))
    h.assert_false(strict.valid(0, 9))
    h.assert_false(strict.valid(0, 11))
    strict.advance()?
    try strict.complete(1, 10)?; h.fail("frame == base_frame") end
    try strict.complete(1, 12)?; h.fail("strict gap") end
    strict.complete(1, 11)?
    h.assert_eq[U64](11, strict.last_frame())
    h.assert_true(strict.valid(1, 11))
    h.assert_false(strict.valid(1, 12))

    strict.reset(20)
    h.assert_eq[U64](20, strict.base_frame())
    h.assert_eq[U64](20, strict.last_frame())
    h.assert_eq[U64](0, strict.sequence)
    h.assert_true(strict.valid(0, 20))

    let ns = _Counts(false, 10)
    h.assert_true(ns.valid(0, 10))
    h.assert_true(ns.valid(0, 15))
    h.assert_false(ns.valid(0, 9))
    ns.advance()?
    try ns.complete(1, 10)?; h.fail("non-strict frame == base_frame") end
    ns.complete(1, 13)?
    ns.advance()?
    try ns.complete(2, 12)?; h.fail("frame before last") end
    ns.complete(2, 13)?
    h.assert_true(ns.valid(2, 15))
    h.assert_false(ns.valid(2, 12))

    let ov = _Counts(true, U64.max_value() - 1)
    ov.advance()?
    ov.complete(1, U64.max_value())?
    ov.advance()?
    try ov.complete(2, U64.max_value())?; h.fail("base + seq overflow") end
    h.assert_false(ov.valid(2, U64.max_value()))

  fun _test_requests_reject_and_handshake(h: pt.TestHelper) ? =>
    let cid: _Bytes = recover val Array[U8].init(0x21, 16) end
    let fresh_l = _ListenerDiskState(None, None, None)
    let idle = _ScriptedWrite(true, false)
    let refused = _ScriptedWrite(false, true)
    let inflight = _ScriptedWrite(false, false)

    let q_mis: _CoordRequests = _CoordRequests
    h.assert_true(q_mis.reject_reason() is None)
    let mis_act = q_mis.received(_CoordMismatch)? as _CoordReqSend
    h.assert_eq[String](
      "peer / job mismatch", (mis_act.control as _CoordReject).reason)
    h.assert_eq[String]("peer / job mismatch", q_mis.reject_reason() as String)
    q_mis.accepted()
    h.assert_eq[String]("peer / job mismatch", q_mis.reject_reason() as String)
    let close_mis = q_mis.sent()? as _CoordReqCloseAfterReject
    h.assert_eq[String]("peer / job mismatch", close_mis.reason)
    h.assert_false(q_mis.confirmed())
    h.assert_eq[String]("peer / job mismatch", q_mis.reject_reason() as String)
    h.assert_false(q_mis.readable())
    try q_mis.received(_CoordBusy(0, 0))?; h.fail("read in SentReject") end

    let q_rj0: _CoordRequests = _CoordRequests
    let rj0 = q_rj0.received(_CoordReject("boom"))? as _CoordReqRemoteReject
    h.assert_eq[String]("boom", rj0.reason)
    h.assert_true(q_rj0.reject_reason() is None)

    let q_rjr: _CoordRequests = _CoordRequests
    q_rjr.received(_CoordHello(fresh_l))? as _CoordReqPlan
    let b0 = (q_rjr.tick(true)? as _CoordReqSend).control as _CoordBusy
    h.assert_eq[U64](0, b0.epoch)
    h.assert_eq[U64](0, b0.sequence)
    h.assert_true(q_rjr.sent()? is None)
    h.assert_true(q_rjr.tick(false)? is None)
    try q_rjr.plan_rejected("", idle)?; h.fail("empty reject") end
    let long_err = String.from_array(recover val Array[U8].init('e', 5000) end)
    let rep_rj =
      (q_rjr.plan_rejected(long_err, refused)? as _CoordReqReplace).control
        as _CoordReject
    h.assert_eq[USize](4096, rep_rj.reason.size())
    h.assert_eq[String](long_err, q_rjr.reject_reason() as String)
    q_rjr.accepted()
    h.assert_eq[String](long_err, q_rjr.reject_reason() as String)
    h.assert_eq[String](
      long_err, (q_rjr.sent()? as _CoordReqCloseAfterReject).reason)
    h.assert_eq[String](long_err, q_rjr.reject_reason() as String)

    let q_rjp: _CoordRequests = _CoordRequests
    q_rjp.received(_CoordHello(fresh_l))? as _CoordReqPlan
    let long_pend =
      String.from_array(recover val Array[U8].init('p', 4500) end)
    h.assert_true(q_rjp.plan_rejected(long_pend, inflight)? is None)
    h.assert_eq[String](long_pend, q_rjp.reject_reason() as String)
    let sched_rj = q_rjp.sent()? as _CoordReqSchedule
    h.assert_eq[USize](4096, (sched_rj.control as _CoordReject).reason.size())
    h.assert_eq[String](long_pend, q_rjp.reject_reason() as String)
    q_rjp.accepted()
    h.assert_eq[String](
      long_pend, (q_rjp.sent()? as _CoordReqCloseAfterReject).reason)

    let msg1 = _RecoverMsg(cid, 2, _ActionFresh)
    let q_wr1: _CoordRequests = _CoordRequests
    q_wr1.received(_CoordHello(fresh_l))? as _CoordReqPlan
    let rec_send =
      (q_wr1.plan_ready(msg1, idle)? as _CoordReqSend).control as _CoordRecover
    h.assert_eq[U64](2, rec_send.msg.active_epoch)
    q_wr1.accepted()
    let rj1 =
      q_wr1.received(_CoordReject("corrupt"))? as _CoordReqRemoteReject
    h.assert_eq[String]("corrupt", rj1.reason)

    let q_wr2: _CoordRequests = _CoordRequests
    q_wr2.received(_CoordHello(fresh_l))? as _CoordReqPlan
    let rec_rep =
      (q_wr2.plan_ready(msg1, refused)? as _CoordReqReplace).control
        as _CoordRecover
    h.assert_eq[U64](2, rec_rep.msg.active_epoch)
    q_wr2.accepted()
    h.assert_true(q_wr2.received(_CoordBusy(2, 0))? is _CoordReqSilence)
    try q_wr2.received(_CoordBusy(1, 0))?; h.fail("wrong epoch busy") end
    try q_wr2.received(_CoordReady(1))?; h.fail("wrong epoch ready") end
    h.assert_true(q_wr2.received(_CoordReady(2))? is None)
    try q_wr2.received(_CoordReject("late"))?; h.fail("reject after ready") end
    h.assert_true(q_wr2.sent()? is _CoordReqOpenInput)

  fun _test_requests_2pc_and_shutdown(h: pt.TestHelper) ? =>
    let cid: _Bytes = recover val Array[U8].init(0x21, 16) end
    let dig: _Bytes = recover val Array[U8].init(0x31, 32) end
    let fresh_l = _ListenerDiskState(None, None, None)
    let idle = _ScriptedWrite(true, false)
    let refused = _ScriptedWrite(false, true)
    let inflight = _ScriptedWrite(false, false)
    let msg1 = _RecoverMsg(cid, 2, _ActionFresh)

    let q: _CoordRequests = _CoordRequests
    q.received(_CoordHello(fresh_l))? as _CoordReqPlan
    try
      q.plan_ready(_RecoverMsg(cid, 0, _ActionFresh), idle)?
      h.fail("invalid recover msg")
    end
    h.assert_true(q.plan_ready(msg1, inflight)? is None)
    let rec_sched = (q.sent()? as _CoordReqSchedule).control as _CoordRecover
    h.assert_eq[U64](2, rec_sched.msg.active_epoch)
    q.accepted()
    h.assert_true(q.sent()? is _CoordReqSilence)
    h.assert_true(q.received(_CoordReady(2))? is _CoordReqOpenInput)
    let st_send = q.ready()? as _CoordReqSend
    h.assert_eq[U64](2, (st_send.control as _CoordStarted).epoch)
    h.assert_true(q.sent()? is _CoordReqStarted)

    q.write()?
    try q.received(_CoordBusy(2, 0))?; h.fail("seq 0 busy in WaitCredit") end
    try q.received(_CoordBusy(1, 1))?; h.fail("wrong epoch busy") end
    h.assert_true(q.received(_CoordBusy(2, 1))? is _CoordReqSilence)
    try q.received(_CoordCredit(1, 1))?; h.fail("wrong epoch credit") end
    h.assert_true(q.received(_CoordCredit(2, 1))? is None)
    h.assert_true(q.sent()? is _CoordReqRelease)

    try q.prepare(2, 1)?; h.fail("non-consecutive cp_id") end
    try q.prepare(1, 0)?; h.fail("position zero") end
    let p1 = (q.prepare(1, 5)? as _CoordReqSend).control as _CoordPrepare
    h.assert_eq[U64](2, p1.epoch)
    h.assert_eq[U64](1, p1.cp_id)
    h.assert_eq[U64](5, p1.position)
    h.assert_true(q.received(_CoordBusy(2, 0))? is _CoordReqSilence)
    try q.received(_CoordPrepared(1, 1, dig))?; h.fail("wrong epoch prep") end
    try q.received(_CoordPrepared(2, 2, dig))?; h.fail("wrong cp_id prep") end
    h.assert_true(q.received(_CoordPrepared(2, 1, dig))? is None)
    h.assert_false(q.readable())
    let prep_ready = q.sent()? as _CoordReqPreparedReady
    h.assert_eq[U64](1, prep_ready.cp_id)
    h.assert_eq[U64](5, prep_ready.position)
    h.assert_true(_DigestBytes.equal(dig, prep_ready.digest))

    let b_loc = (q.tick(true)? as _CoordReqSend).control as _CoordBusy
    h.assert_eq[U64](2, b_loc.epoch)
    h.assert_eq[U64](0, b_loc.sequence)
    h.assert_true(q.sent()? is None)
    h.assert_true(q.local_committed(inflight)? is None)
    let cm1 = (q.sent()? as _CoordReqSchedule).control as _CoordCommit
    h.assert_eq[U64](2, cm1.epoch)
    h.assert_eq[U64](1, cm1.cp_id)
    q.accepted()
    h.assert_true(q.sent()? is _CoordReqSilence)
    h.assert_true(q.received(_CoordBusy(2, 0))? is _CoordReqSilence)
    try q.received(_CoordBusy(1, 0))?; h.fail("wrong epoch busy committed") end
    try q.received(_CoordBusy(2, 1))?; h.fail("nonzero seq busy committed") end
    try q.received(_CoordCommitted(1, 1))?; h.fail("wrong ep committed") end
    try q.received(_CoordCommitted(2, 2))?; h.fail("wrong cp_id committed") end
    let cm_done = q.received(_CoordCommitted(2, 1))? as _CoordReqCommittedDone
    h.assert_eq[U64](1, cm_done.cp_id)
    h.assert_eq[U64](5, cm_done.position)

    try q.prepare(2, 5)?; h.fail("pos == last_saved_pos") end
    try q.prepare(2, 4)?; h.fail("pos < last_saved_pos") end
    let p2 = (q.prepare(2, 8)? as _CoordReqSend).control as _CoordPrepare
    h.assert_eq[U64](2, p2.cp_id)
    h.assert_eq[U64](8, p2.position)
    h.assert_true(q.sent()? is _CoordReqSilence)
    let prep2 = q.received(_CoordPrepared(2, 2, dig))? as _CoordReqPreparedReady
    h.assert_eq[U64](2, prep2.cp_id)
    let cm2 =
      (q.local_committed(refused)? as _CoordReqReplace).control as _CoordCommit
    h.assert_eq[U64](2, cm2.epoch)
    h.assert_eq[U64](2, cm2.cp_id)
    q.accepted()
    h.assert_true(q.received(_CoordCommitted(2, 2))? is None)
    let cm_done2 = q.sent()? as _CoordReqCommittedDone
    h.assert_eq[U64](2, cm_done2.cp_id)
    h.assert_eq[U64](8, cm_done2.position)

    try q.drain(7)?; h.fail("drain before last_saved_pos") end
    let end_ctrl = (q.drain(8)? as _CoordReqSend).control as _CoordEnd
    h.assert_eq[U64](2, end_ctrl.epoch)
    h.assert_eq[U64](1, end_ctrl.sequence)
    h.assert_eq[U64](8, end_ctrl.count)
    h.assert_true(q.sent()? is _CoordReqWaitDrain)
    try q.received(_CoordDrained(1, 1, 8))?; h.fail("wrong epoch drained") end
    try q.received(_CoordDrained(2, 0, 8))?; h.fail("wrong seq drained") end
    try q.received(_CoordDrained(2, 1, 7))?; h.fail("wrong count drained") end
    let cf_ctrl = (q.received(_CoordDrained(2, 1, 8))? as _CoordReqConfirm)
      .control
    h.assert_eq[U64](2, cf_ctrl.epoch)
    h.assert_eq[U64](1, cf_ctrl.sequence)
    h.assert_eq[U64](8, cf_ctrl.count)
    h.assert_false(q.confirmed())
    h.assert_true(q.sent()? is _CoordReqClosePeer)
    h.assert_true(q.confirmed())

    let q_rev: _CoordRequests = _CoordRequests
    q_rev.received(_CoordHello(fresh_l))? as _CoordReqPlan
    q_rev.plan_ready(msg1, idle)? as _CoordReqSend
    q_rev.accepted()
    h.assert_true(q_rev.sent()? is _CoordReqSilence)
    h.assert_true(q_rev.received(_CoordReady(2))? is _CoordReqOpenInput)
    q_rev.ready()? as _CoordReqSend
    h.assert_true(q_rev.sent()? is _CoordReqStarted)
    q_rev.drain(0)? as _CoordReqSend
    h.assert_true(q_rev.received(_CoordDrained(2, 0, 0))? is None)
    let cf_rev = (q_rev.sent()? as _CoordReqConfirm).control
    h.assert_eq[U64](2, cf_rev.epoch)
    h.assert_true(q_rev.sent()? is _CoordReqClosePeer)
    h.assert_true(q_rev.confirmed())

  fun _test_replies_reject_and_handshake(h: pt.TestHelper) ? =>
    let cid: _Bytes = recover val Array[U8].init(0x41, 16) end
    let idle = _ScriptedWrite(true, false)
    let refused = _ScriptedWrite(false, true)
    let inflight = _ScriptedWrite(false, false)
    let msg1 = _RecoverMsg(cid, 3, _ActionFresh)

    let r_rj0 = _CoordReplies(true)
    h.assert_true(r_rj0.reject_reason() is None)
    let rj_act = r_rj0.received(_CoordReject("nope"))? as _CoordRepRemoteReject
    h.assert_eq[String]("nope", rj_act.reason)
    h.assert_true(r_rj0.reject_reason() is None)

    let r_val = _CoordReplies(false)
    h.assert_true(r_val.sent()? is _CoordRepSilence)
    r_val.received(_CoordRecover(msg1))? as _CoordRepValidate
    try r_val.reject("", idle)?; h.fail("empty validating reject") end
    let val_rj =
      (r_val.reject("stale plan", idle)? as _CoordRepSend).control
        as _CoordReject
    h.assert_eq[String]("stale plan", val_rj.reason)
    h.assert_eq[String]("stale plan", r_val.reject_reason() as String)
    r_val.accepted()
    h.assert_eq[String](
      "stale plan", (r_val.sent()? as _CoordRepCloseAfterReject).reason)
    h.assert_false(r_val.confirmed())
    h.assert_eq[String]("stale plan", r_val.reject_reason() as String)
    h.assert_false(r_val.readable())
    try r_val.received(_CoordBusy(0, 0))?; h.fail("read in SentReject") end

    let r_hb = _CoordReplies(false)
    h.assert_true(r_hb.received(_CoordBusy(0, 0))? is _CoordRepPeerBusy)
    try r_hb.received(_CoordBusy(1, 0))?; h.fail("nonzero epoch busy") end
    h.assert_true(r_hb.sent()? is _CoordRepSilence)
    r_hb.received(_CoordRecover(msg1))? as _CoordRepValidate
    r_hb.start_recovery()?
    let rb = (r_hb.tick(true)? as _CoordRepSend).control as _CoordBusy
    h.assert_eq[U64](3, rb.epoch)
    h.assert_eq[U64](0, rb.sequence)
    h.assert_true(r_hb.sent()? is None)
    let rep_rj =
      (r_hb.reject("bad body", refused)? as _CoordRepReplace).control
        as _CoordReject
    h.assert_eq[String]("bad body", rep_rj.reason)
    h.assert_eq[String]("bad body", r_hb.reject_reason() as String)
    r_hb.accepted()
    h.assert_eq[String](
      "bad body", (r_hb.sent()? as _CoordRepCloseAfterReject).reason)

    let r_rjp = _CoordReplies(false)
    h.assert_true(r_rjp.received(_CoordRecover(msg1))? is None)
    h.assert_false(r_rjp.readable())
    let val_act = r_rjp.sent()? as _CoordRepValidate
    h.assert_eq[U64](3, val_act.msg.active_epoch)
    r_rjp.start_recovery()?
    let long_reason =
      String.from_array(recover val Array[U8].init('z', 4500) end)
    h.assert_true(r_rjp.reject(long_reason, inflight)? is None)
    h.assert_eq[String](long_reason, r_rjp.reject_reason() as String)
    let sched_rj =
      (r_rjp.sent()? as _CoordRepSchedule).control as _CoordReject
    h.assert_eq[USize](4096, sched_rj.reason.size())
    r_rjp.accepted()
    h.assert_eq[String](
      long_reason, (r_rjp.sent()? as _CoordRepCloseAfterReject).reason)

    let r_ref = _CoordReplies(false)
    h.assert_true(r_ref.sent()? is _CoordRepSilence)
    r_ref.received(_CoordRecover(msg1))? as _CoordRepValidate
    r_ref.start_recovery()?
    h.assert_true(r_ref.restored()? is _CoordRepOpenSink)
    let os_b = (r_ref.tick(true)? as _CoordRepSend).control as _CoordBusy
    h.assert_eq[U64](3, os_b.epoch)
    h.assert_eq[U64](0, os_b.sequence)
    h.assert_true(r_ref.tick(false)? is None)
    h.assert_true(r_ref.sent()? is None)
    let rdy_rep =
      (r_ref.connected(refused)? as _CoordRepReplace).control as _CoordReady
    h.assert_eq[U64](3, rdy_rep.epoch)
    r_ref.accepted()

  fun _test_replies_2pc_and_shutdown(h: pt.TestHelper) ? =>
    let cid: _Bytes = recover val Array[U8].init(0x41, 16) end
    let dig: _Bytes = recover val Array[U8].init(0x51, 32) end
    let short_dig: _Bytes = recover val Array[U8].init(0x51, 31) end
    let idle = _ScriptedWrite(true, false)
    let refused = _ScriptedWrite(false, true)
    let inflight = _ScriptedWrite(false, false)
    let msg1 = _RecoverMsg(cid, 3, _ActionFresh)

    let r = _CoordReplies(false)
    h.assert_true(r.sent()? is _CoordRepSilence)
    r.received(_CoordRecover(msg1))? as _CoordRepValidate
    r.start_recovery()?
    h.assert_true(r.restored()? is _CoordRepOpenSink)
    h.assert_true(r.connected(inflight)? is None)
    let rdy_sched = (r.sent()? as _CoordRepSchedule).control as _CoordReady
    h.assert_eq[U64](3, rdy_sched.epoch)
    r.accepted()
    try r.received(_CoordStarted(2))?; h.fail("wrong epoch started") end
    h.assert_true(r.received(_CoordStarted(3))? is None)
    h.assert_true(r.defer_drain())
    h.assert_true(r.sent()? is _CoordRepStarted)
    h.assert_false(r.defer_drain())

    h.assert_true(r.received(_CoordData)? is _CoordData)
    let pb1 = (r.tick(true)? as _CoordRepSend).control as _CoordBusy
    h.assert_eq[U64](3, pb1.epoch)
    h.assert_eq[U64](1, pb1.sequence)
    let cr1 =
      (r.completed(1, 1, refused)? as _CoordRepReplace).control as _CoordCredit
    h.assert_eq[U64](3, cr1.epoch)
    h.assert_eq[U64](1, cr1.sequence)
    r.accepted()
    h.assert_true(r.sent()? is None)

    h.assert_true(r.received(_CoordData)? is _CoordData)
    h.assert_true(r.completed(2, 2, inflight)? is None)
    let cr2 = (r.sent()? as _CoordRepSchedule).control as _CoordCredit
    h.assert_eq[U64](3, cr2.epoch)
    h.assert_eq[U64](2, cr2.sequence)
    r.accepted()
    h.assert_true(r.sent()? is None)

    try r.received(_CoordPrepare(2, 1, 5))?; h.fail("wrong epoch prepare") end
    try r.received(_CoordPrepare(3, 2, 5))?; h.fail("wrong cp_id prepare") end
    try r.received(_CoordPrepare(3, 1, 1))?; h.fail("prepare below last") end
    let pr1 = r.received(_CoordPrepare(3, 1, 5))? as _CoordRepPrepare
    h.assert_eq[U64](1, pr1.cp_id)
    h.assert_eq[U64](5, pr1.position)
    let pb2 = (r.tick(true)? as _CoordRepSend).control as _CoordBusy
    h.assert_eq[U64](3, pb2.epoch)
    h.assert_eq[U64](0, pb2.sequence)
    try r.prepared(2, dig, idle)?; h.fail("wrong cp_id prepared") end
    try r.prepared(1, short_dig, idle)?; h.fail("short digest prepared") end
    h.assert_true(r.prepared(1, dig, inflight)? is None)
    let pd1 = (r.sent()? as _CoordRepSchedule).control as _CoordPrepared
    h.assert_eq[U64](3, pd1.epoch)
    h.assert_eq[U64](1, pd1.cp_id)
    h.assert_true(_DigestBytes.equal(dig, pd1.digest))
    r.accepted()
    h.assert_true(r.received(_CoordBusy(3, 0))? is _CoordRepSilence)
    try r.received(_CoordBusy(2, 0))?; h.fail("wrong epoch busy commit") end
    try r.received(_CoordBusy(3, 1))?; h.fail("nonzero seq busy commit") end
    try r.received(_CoordCommit(2, 1))?; h.fail("wrong epoch commit") end
    try r.received(_CoordCommit(3, 2))?; h.fail("wrong cp_id commit") end
    h.assert_true(r.received(_CoordCommit(3, 1))? is None)
    h.assert_eq[U64](1, (r.sent()? as _CoordRepCommit).cp_id)
    let pb3 = (r.tick(true)? as _CoordRepSend).control as _CoordBusy
    h.assert_eq[U64](3, pb3.epoch)
    h.assert_eq[U64](0, pb3.sequence)
    try r.committed(2, idle)?; h.fail("wrong cp_id committed") end
    let cd1 =
      (r.committed(1, refused)? as _CoordRepReplace).control as _CoordCommitted
    h.assert_eq[U64](3, cd1.epoch)
    h.assert_eq[U64](1, cd1.cp_id)
    r.accepted()
    h.assert_true(r.sent()? is None)

    try r.received(_CoordPrepare(3, 2, 5))?; h.fail("pos == last_saved") end
    try r.received(_CoordEnd(2, 2, 5))?; h.fail("wrong epoch end") end
    try r.received(_CoordEnd(3, 1, 5))?; h.fail("wrong seq end") end
    try r.received(_CoordEnd(3, 2, 4))?; h.fail("end before last_saved") end

    let pr2 = r.received(_CoordPrepare(3, 2, 6))? as _CoordRepPrepare
    h.assert_eq[U64](2, pr2.cp_id)
    let pd2 =
      (r.prepared(2, dig, refused)? as _CoordRepReplace).control
        as _CoordPrepared
    h.assert_eq[U64](2, pd2.cp_id)
    h.assert_true(_DigestBytes.equal(dig, pd2.digest))
    r.accepted()
    h.assert_true(r.sent()? is _CoordRepSilence)
    let cm2 = r.received(_CoordCommit(3, 2))? as _CoordRepCommit
    h.assert_eq[U64](2, cm2.cp_id)
    h.assert_true(r.committed(2, inflight)? is None)
    let cd2 = (r.sent()? as _CoordRepSchedule).control as _CoordCommitted
    h.assert_eq[U64](3, cd2.epoch)
    h.assert_eq[U64](2, cd2.cp_id)
    r.accepted()
    h.assert_true(r.sent()? is None)

    h.assert_true(r.received(_CoordData)? is _CoordData)
    try r.completed(3, 5, idle)?; h.fail("frame below last_saved") end
    try r.completed(3, 6, idle)?; h.fail("frame == last_saved") end
    let cr3 =
      (r.completed(3, 7, idle)? as _CoordRepSend).control as _CoordCredit
    h.assert_eq[U64](3, cr3.epoch)
    h.assert_eq[U64](3, cr3.sequence)
    r.accepted()

    h.assert_true(r.received(_CoordEnd(3, 3, 7))? is _CoordRepEnd)
    h.assert_true(r.drained(false)? is None)
    let dr = (r.sent()? as _CoordRepSchedule).control as _CoordDrained
    h.assert_eq[U64](3, dr.epoch)
    h.assert_eq[U64](3, dr.sequence)
    h.assert_eq[U64](7, dr.count)
    r.accepted()
    h.assert_true(r.sent()? is _CoordRepWaitConfirm)
    try r.received(_CoordConfirm(2, 3, 7))?; h.fail("wrong epoch confirm") end
    try r.received(_CoordConfirm(3, 2, 7))?; h.fail("wrong seq confirm") end
    try r.received(_CoordConfirm(3, 3, 6))?; h.fail("wrong count confirm") end
    h.assert_true(r.received(_CoordConfirm(3, 3, 7))? is _CoordRepClosePeer)
    h.assert_true(r.confirmed())

    let r_rev = _CoordReplies(true)
    h.assert_true(r_rev.sent()? is _CoordRepSilence)
    r_rev.received(_CoordRecover(msg1))? as _CoordRepValidate
    r_rev.start_recovery()?
    h.assert_true(r_rev.restored()? is _CoordRepOpenSink)
    r_rev.connected(idle)? as _CoordRepSend
    r_rev.accepted()
    h.assert_true(r_rev.sent()? is None)
    h.assert_true(r_rev.received(_CoordStarted(3))? is _CoordRepStarted)
    h.assert_true(r_rev.received(_CoordEnd(3, 0, 0))? is _CoordRepEnd)
    r_rev.drained(true)? as _CoordRepSend
    r_rev.accepted()
    h.assert_true(r_rev.received(_CoordConfirm(3, 0, 0))? is None)
    h.assert_true(r_rev.sent()? is _CoordRepClosePeer)
    h.assert_true(r_rev.confirmed())

    _test_restored_floor_in_state_machines(h)?

  fun _test_restored_floor_in_state_machines(h: pt.TestHelper) ? =>
    let cid: _Bytes = recover val Array[U8].init(0x45, 16) end
    let dig: _Bytes = recover val Array[U8].init(0x55, 32) end
    let idle = _ScriptedWrite(true, false)
    let rmsg = _RecoverMsg(cid, 4, _ActionRestoreCurrent(2, 10, 3, dig))

    let q: _CoordRequests = _CoordRequests
    q.received(_CoordHello(_ListenerDiskState(None, None, None)))?
      as _CoordReqPlan
    q.plan_ready(rmsg, idle)? as _CoordReqSend
    q.accepted()
    h.assert_true(q.sent()? is _CoordReqSilence)
    h.assert_true(q.received(_CoordReady(4))? is _CoordReqOpenInput)
    q.ready()? as _CoordReqSend
    h.assert_true(q.sent()? is _CoordReqStarted)
    try q.prepare(2, 11)?; h.fail("old cp_id after restore") end
    try q.prepare(3, 10)?; h.fail("pos == restored last_saved_pos") end
    try q.drain(9)?; h.fail("drain < restored last_saved_pos") end
    let qp = (q.prepare(3, 11)? as _CoordReqSend).control as _CoordPrepare
    h.assert_eq[U64](3, qp.cp_id)
    h.assert_eq[U64](11, qp.position)

    let r = _CoordReplies(false)
    h.assert_true(r.sent()? is _CoordRepSilence)
    r.received(_CoordRecover(rmsg))? as _CoordRepValidate
    r.start_recovery()?
    h.assert_true(r.restored()? is _CoordRepOpenSink)
    r.connected(idle)? as _CoordRepSend
    r.accepted()
    h.assert_true(r.sent()? is None)
    h.assert_true(r.received(_CoordStarted(4))? is _CoordRepStarted)
    try r.received(_CoordPrepare(4, 3, 10))?; h.fail("prepare == target") end
    try r.received(_CoordEnd(4, 0, 9))?; h.fail("end < target") end
    h.assert_true(r.received(_CoordData)? is _CoordData)
    try r.completed(1, 10, idle)?; h.fail("completed == target") end
    r.completed(1, 11, idle)? as _CoordRepSend
    r.accepted()
    let rp = r.received(_CoordPrepare(4, 3, 11))? as _CoordRepPrepare
    h.assert_eq[U64](3, rp.cp_id)
    h.assert_eq[U64](11, rp.position)

class \nodoc\ _CoordReplayCtx is (_ReplayContext & _Sender)
  var phase: _ReplayPhase = _ReplayConnecting
  embed _frames: _Frames = _Frames(_ReplayWire.limit())
  embed _reader: m.ZeroCopyReader = m.ZeroCopyReader
  embed _send: _Send = _Send
  let _session: _ConnectorSession
  var muted: Bool = false
  var failed_reason: (String | None) = None
  var ended_count: (U64 | None) = None
  var ready_count: USize = 0
  var scheduled_resumes: USize = 0
  var scheduled_steps: USize = 0
  var last_prepare: ((U64, U64) | None) = None
  var last_commit: (U64 | None) = None
  var last_send_id: USize = 0
  var close_calls: USize = 0
  var session_disposed: Bool = false
  embed sent_frames: Array[_Bytes] = Array[_Bytes]
  embed sink_writes: Array[Array[ByteSeq] val] = Array[Array[ByteSeq] val]

  new create(session: _ConnectorSession iso) =>
    _session = consume session

  fun ref send(data: Array[ByteSeq] val): net.SendResult =>
    sent_frames.push(_Join(data))
    last_send_id = last_send_id + 1
    _send.accepted(last_send_id)
    net.SendAccepted

  fun ref arm(): Bool => true
  fun ref cancel() => None
  fun ref set_phase(next: _ReplayPhase) => phase = next
  fun ref mute() => muted = true
  fun ref unmute() => muted = false
  fun ref close_socket() => close_calls = close_calls + 1
  fun ref hard_close() => None
  fun ref arm_deadline(): Bool => true
  fun ref cancel_deadline() => None
  fun ref deadline_fired(id: USize): Bool => false
  fun ref send_offer(data: Array[ByteSeq] val): Bool => _send.offer(data, this)
  fun ref send_flush(): Bool => _send.flush(this)
  fun ref send_accepted(id: USize) => _send.accepted(id)
  fun ref send_sent(id: USize): Bool => _send.sent(id, this)
  fun ref send_expired(): Bool => false
  fun ref send_close() => _send.close()
  fun ref receive_bytes(data: Array[U8] iso) => _frames.receive(consume data)
  fun ref frames_empty(): Bool => _frames.empty()

  fun ref frames_next(): (Array[U8] val | _Oversized | _InvalidHeader | None) =>
    _frames.next()

  fun ref decode_inbound(data: Array[U8] val): (_ReplayInbound | String) =>
    _ReplayWire.decode_inbound(data, _reader)

  fun stream_id(): String => _session.stream_id()
  fun completed(): U64 => _session.completed()
  fun should_checkpoint(): Bool => _session.should_checkpoint()
  fun has_unsaved_work(): Bool => _session.has_unsaved_work()
  fun driver_pending(): Bool => _session.driver_pending()

  fun ref flush_windows(): Bool => false

  fun ref driver_start(payload: Array[U8] val): _Action =>
    _session.driver_start(payload)

  fun ref driver_resume(): _Action => _session.driver_resume()
  fun ref driver_written(): Bool => _session.driver_written()
  fun ref driver_close(): (String | None) => _session.driver_close()

  fun ref start_checkpoint()
    : (_ReplayWaitDownstream | _DriverBusy | String | None)
  =>
    match \exhaustive\ _session.begin_prepare()
    | (let cp_id: U64, let pos: U64) =>
      last_prepare = (cp_id, pos)
      _ReplayWaitDownstream
    | _DriverBusy => _DriverBusy
    | let err: String => err
    end

  fun ref start_local_commit(cp_id: U64, digest: _Bytes): (String | None) =>
    _session.begin_local_commit(cp_id, digest)

  fun ref step_checkpoint()
    : (_StepProgress | U64 | _ReplayWaitDownstream | String)
  =>
    match \exhaustive\ _session.step_local_commit()
    | _StepProgress => _StepProgress
    | (let cp_id: U64, _) =>
      last_commit = cp_id
      _ReplayWaitDownstream
    | let err: String => err
    end

  fun ref finish_downstream_commit(cp_id: U64): (U64 | String) =>
    _session.finish_commit(cp_id)

  fun ref stop_replay(reason: (String | None)) =>
    _ReplayOps.stop_session(this, reason)

  fun ref write_record(record: _WorkerRecord) => _Unreachable()

  fun ref dispose_session() =>
    session_disposed = true
    _session.dispose()

  fun ref write_sink(output: Array[ByteSeq] val) => sink_writes.push(output)
  fun ref schedule_resume() => scheduled_resumes = scheduled_resumes + 1
  fun ref schedule_checkpoint_step() => scheduled_steps = scheduled_steps + 1
  fun ref notify_ready() => ready_count = ready_count + 1
  fun ref notify_end_input(count: U64) => ended_count = count
  fun ref notify_store_released() => None
  fun ref notify_failed(reason: String) => failed_reason = reason

class \nodoc\ iso _TestCoordReplay2PC is pt.UnitTest
  fun name(): String => "coord/replay-2pc"

  fun apply(h: pt.TestHelper) ? =>
    let auth = files.FileAuth(h.env.root)
    let dir = files.FilePath.mkdtemp(auth, "fitz-r2pc-")?
    h.dispose_when_done(_RemoveDir(dir))
    let app = _CoordApp.two_keyed()
    let cspec =
      app._coordinated_spec("App", "rev/1", _CoordConnectorRole, 3)
        as _CoordinatedSpec
    let cid: _Bytes = recover val Array[U8].init(0x61, 16) end
    let dig: _Bytes = recover val Array[U8].init(0x71, 32) end

    let sess = _open_ready_connector(h, dir, cspec, cid, 2)?
    let ctx = _CoordReplayCtx(consume sess)
    try
      ctx.phase.on_started(ctx)
      ctx.phase.on_sent(ctx, ctx.last_send_id)
      h.assert_eq[USize](1, ctx.ready_count)
      ctx.phase.start_reading(ctx)

      let f1 = _ReplayTestMsg.framed_data(1, "a".array())?
      let f2 = _ReplayTestMsg.framed_data(2, "b".array())?
      let f3 = _ReplayTestMsg.framed_data(3, "c".array())?
      let f4 = _ReplayTestMsg.framed_data(4, "d".array())?
      ctx.phase.on_received(ctx, recover iso f1.clone() end)
      ctx.phase.written(ctx)
      ctx.phase.on_received(ctx, recover iso f2.clone() end)
      ctx.phase.written(ctx)
      h.assert_true(_CoordPhaseCheck.preparing(ctx.phase, false))
      (let cp1, let pos1) = ctx.last_prepare as (U64, U64)
      h.assert_eq[U64](1, cp1)
      h.assert_eq[U64](2, pos1)

      ctx.phase.on_received(ctx, recover iso f3.clone() end)
      h.assert_true(ctx.failed_reason is None)
      let steps_before_1 = ctx.scheduled_steps
      ctx.phase.downstream_prepared(ctx, 1, dig)
      h.assert_eq[USize](steps_before_1 + 1, ctx.scheduled_steps)
      h.assert_true(_PhaseCheck.checkpointing(ctx.phase, false))
      while _PhaseCheck.checkpointing(ctx.phase, false) do
        let prev_steps = ctx.scheduled_steps
        ctx.phase.step_checkpoint(ctx)
        if _PhaseCheck.checkpointing(ctx.phase, false) then
          h.assert_eq[USize](prev_steps + 1, ctx.scheduled_steps)
        end
      end
      h.assert_true(_CoordPhaseCheck.committing(ctx.phase, false))
      h.assert_eq[U64](1, ctx.last_commit as U64)
      ctx.phase.on_received(ctx, recover iso f4.clone() end)
      h.assert_true(ctx.failed_reason is None)
      ctx.phase.downstream_committed(ctx, 1)
      h.assert_true(_PhaseCheck.sending_ack(ctx.phase, false))
      _assert_ckpt(h, ctx.sent_frames(1)?, 2)?
      ctx.phase.on_sent(ctx, ctx.last_send_id)
      h.assert_true(ctx.failed_reason is None)
      h.assert_true(ctx.phase is _ReplayWaitingSink)
      ctx.phase.written(ctx)
      h.assert_true(ctx.phase is _ReplayWaitingSink)
      ctx.phase.written(ctx)
      h.assert_eq[U64](4, ctx.completed())
      h.assert_true(_CoordPhaseCheck.preparing(ctx.phase, false))
      let steps_before_2 = ctx.scheduled_steps
      ctx.phase.downstream_prepared(ctx, 2, dig)
      h.assert_eq[USize](steps_before_2 + 1, ctx.scheduled_steps)
      while _PhaseCheck.checkpointing(ctx.phase, false) do
        ctx.phase.step_checkpoint(ctx)
      end
      ctx.phase.downstream_committed(ctx, 2)
      _assert_ckpt(h, ctx.sent_frames(2)?, 4)?
      ctx.phase.on_sent(ctx, ctx.last_send_id)

      let f5 = _ReplayTestMsg.framed_data(5, "e".array())?
      let f_end5 = _ReplayTestMsg.framed_end(5)
      ctx.phase.on_received(ctx, recover iso f5.clone() end)
      ctx.phase.written(ctx)
      ctx.phase.on_received(ctx, recover iso f_end5.clone() end)
      h.assert_true(_CoordPhaseCheck.preparing(ctx.phase, true))
      (let cp3, let pos3) = ctx.last_prepare as (U64, U64)
      h.assert_eq[U64](3, cp3)
      h.assert_eq[U64](5, pos3)
      let steps_before_3 = ctx.scheduled_steps
      ctx.phase.downstream_prepared(ctx, 3, dig)
      h.assert_eq[USize](steps_before_3 + 1, ctx.scheduled_steps)
      while _PhaseCheck.checkpointing(ctx.phase, true) do
        ctx.phase.step_checkpoint(ctx)
      end
      h.assert_true(_CoordPhaseCheck.committing(ctx.phase, true))
      ctx.phase.downstream_committed(ctx, 3)
      h.assert_true(_PhaseCheck.sending_ack(ctx.phase, true))
      _assert_ckpt(h, ctx.sent_frames(3)?, 5)?
      ctx.phase.on_sent(ctx, ctx.last_send_id)
      h.assert_true(ctx.phase is _ReplayEnded)
      ctx.phase.on_closed(ctx)
      h.assert_eq[U64](5, ctx.ended_count as U64)
      ctx.phase.release_store(ctx)
    else
      ctx.dispose_session()
      error
    end

    _test_phase_error(
      h, auth, cspec, cid, dig, true, true, "unexpected data after end")?
    _test_phase_error(
      h,
      auth,
      cspec,
      cid,
      dig,
      true,
      false,
      "source closed during final checkpoint")?
    _test_phase_error(
      h, auth, cspec, cid, dig, false, false, "source closed before end")?
    _test_downstream_errors_and_dispose(h, auth, cspec, cid, dig)?

  fun _assert_ckpt(h: pt.TestHelper, framed: _Bytes, want_pos: U64) ? =>
    let body = _ReplayTestMsg.check_len(h, framed)?
    h.assert_eq[U64](want_pos, _ReplayTestMsg.decode_checkpointed(body)?)

  fun _test_phase_error(
    h: pt.TestHelper,
    auth: files.FileAuth,
    cspec: _CoordinatedSpec,
    cid: _Bytes,
    dig: _Bytes,
    ending: Bool,
    trailing: Bool,
    expected: String)
    ?
  =>
    let every: U64 = if ending then 10 else 1 end
    let d1 = files.FilePath.mkdtemp(auth, "fitz-r2e1-")?
    h.dispose_when_done(_RemoveDir(d1))
    let c1 = _CoordReplayCtx(_open_ready_connector(h, d1, cspec, cid, every)?)
    try
      c1.phase.on_started(c1)
      c1.phase.on_sent(c1, c1.last_send_id)
      c1.phase.start_reading(c1)
      let f1 = _ReplayTestMsg.framed_data(1, "a".array())?
      let end1 = _ReplayTestMsg.framed_end(1)
      c1.phase.on_received(c1, recover iso f1.clone() end)
      c1.phase.written(c1)
      if ending then
        c1.phase.on_received(c1, recover iso end1.clone() end)
      end
      h.assert_true(_CoordPhaseCheck.preparing(c1.phase, ending))
      if trailing then
        c1.phase.on_received(c1, recover iso [as U8: 1] end)
      else
        c1.phase.on_closed(c1)
      end
      h.assert_true((c1.failed_reason as String).contains(expected))
    else
      c1.dispose_session()
      error
    end

    let d2 = files.FilePath.mkdtemp(auth, "fitz-r2e2-")?
    h.dispose_when_done(_RemoveDir(d2))
    let c2 = _CoordReplayCtx(_open_ready_connector(h, d2, cspec, cid, every)?)
    try
      c2.phase.on_started(c2)
      c2.phase.on_sent(c2, c2.last_send_id)
      c2.phase.start_reading(c2)
      let f1 = _ReplayTestMsg.framed_data(1, "a".array())?
      let end1 = _ReplayTestMsg.framed_end(1)
      c2.phase.on_received(c2, recover iso f1.clone() end)
      c2.phase.written(c2)
      if ending then
        c2.phase.on_received(c2, recover iso end1.clone() end)
      end
      c2.phase.downstream_prepared(c2, 1, dig)
      while _PhaseCheck.checkpointing(c2.phase, ending) do
        c2.phase.step_checkpoint(c2)
      end
      h.assert_true(_CoordPhaseCheck.committing(c2.phase, ending))
      if trailing then
        c2.phase.on_received(c2, recover iso [as U8: 1] end)
      else
        c2.phase.on_closed(c2)
      end
      h.assert_true((c2.failed_reason as String).contains(expected))
    else
      c2.dispose_session()
      error
    end

  fun _test_downstream_errors_and_dispose(
    h: pt.TestHelper,
    auth: files.FileAuth,
    cspec: _CoordinatedSpec,
    cid: _Bytes,
    dig: _Bytes)
    ?
  =>
    let d1 = files.FilePath.mkdtemp(auth, "fitz-r2dp-")?
    h.dispose_when_done(_RemoveDir(d1))
    let c1 = _CoordReplayCtx(_open_ready_connector(h, d1, cspec, cid, 1)?)
    try
      c1.phase.on_started(c1)
      c1.phase.on_sent(c1, c1.last_send_id)
      c1.phase.start_reading(c1)
      c1.phase.on_received(
        c1, recover iso _ReplayTestMsg.framed_data(1, "a".array())?.clone() end)
      c1.phase.written(c1)
      h.assert_true(_CoordPhaseCheck.preparing(c1.phase, false))
      c1.phase.downstream_prepared(c1, 99, dig)
      h.assert_true(c1.phase is _ReplayClosed)
      h.assert_true(c1.session_disposed)
      h.assert_true((c1.failed_reason as String).contains("checkpoint id"))
    else
      c1.dispose_session()
      error
    end

    let d2 = files.FilePath.mkdtemp(auth, "fitz-r2dc-")?
    h.dispose_when_done(_RemoveDir(d2))
    let c2 = _CoordReplayCtx(_open_ready_connector(h, d2, cspec, cid, 1)?)
    try
      c2.phase.on_started(c2)
      c2.phase.on_sent(c2, c2.last_send_id)
      c2.phase.start_reading(c2)
      c2.phase.on_received(
        c2, recover iso _ReplayTestMsg.framed_data(1, "a".array())?.clone() end)
      c2.phase.written(c2)
      c2.phase.downstream_prepared(c2, 1, dig)
      while _PhaseCheck.checkpointing(c2.phase, false) do
        c2.phase.step_checkpoint(c2)
      end
      h.assert_true(_CoordPhaseCheck.committing(c2.phase, false))
      c2.phase.downstream_committed(c2, 99)
      h.assert_true(c2.phase is _ReplayClosed)
      h.assert_true(c2.session_disposed)
      h.assert_true((c2.failed_reason as String).contains("checkpoint id"))
    else
      c2.dispose_session()
      error
    end

    let d3 = files.FilePath.mkdtemp(auth, "fitz-r2d3-")?
    h.dispose_when_done(_RemoveDir(d3))
    let c3 = _CoordReplayCtx(_open_ready_connector(h, d3, cspec, cid, 1)?)
    c3.phase.on_started(c3)
    c3.phase.on_sent(c3, c3.last_send_id)
    c3.phase.start_reading(c3)
    c3.phase.on_received(
      c3, recover iso _ReplayTestMsg.framed_data(1, "a".array())?.clone() end)
    c3.phase.written(c3)
    h.assert_true(_CoordPhaseCheck.preparing(c3.phase, false))
    c3.phase.dispose(c3)
    h.assert_true(c3.phase is _ReplayClosed)
    h.assert_true(c3.session_disposed)
    h.assert_true(c3.failed_reason is None)
    let st3 = _CoordinatedStorage.open(d3, cspec) as _CoordinatedStore
    st3.dispose()

    let d4 = files.FilePath.mkdtemp(auth, "fitz-r2d4-")?
    h.dispose_when_done(_RemoveDir(d4))
    let c4 = _CoordReplayCtx(_open_ready_connector(h, d4, cspec, cid, 1)?)
    c4.phase.on_started(c4)
    c4.phase.on_sent(c4, c4.last_send_id)
    c4.phase.start_reading(c4)
    c4.phase.on_received(
      c4, recover iso _ReplayTestMsg.framed_data(1, "a".array())?.clone() end)
    c4.phase.written(c4)
    c4.phase.downstream_prepared(c4, 1, dig)
    while _PhaseCheck.checkpointing(c4.phase, false) do
      c4.phase.step_checkpoint(c4)
    end
    h.assert_true(_CoordPhaseCheck.committing(c4.phase, false))
    c4.phase.dispose(c4)
    h.assert_true(c4.phase is _ReplayClosed)
    h.assert_true(c4.session_disposed)
    h.assert_true(c4.failed_reason is None)
    let st4 = _CoordinatedStorage.open(d4, cspec) as _CoordinatedStore
    st4.dispose()

  fun _open_ready_connector(
    h: pt.TestHelper,
    dir: files.FilePath,
    cspec: _CoordinatedSpec,
    cid: _Bytes,
    every: U64)
    : _ConnectorSession iso^ ?
  =>
    let s: _ConnectorSession iso =
      match \exhaustive\ _OpenConnectorSession(dir, cspec, every, 1, 1)
      | let opened: _ConnectorSession iso => consume opened
      | let err: String =>
        h.fail("open connector failed: " + err)
        error
      end
    let fresh_l = _ListenerDiskState(None, None, None)
    match s.begin_plan(fresh_l, _FixedClusterGen(cid))
    | let _: _ConnPlanReady => None
    else error
    end
    match s.persist_handshake_epoch()
    | let _: _RecoverMsg => None
    else error
    end
    match s.confirm_peer_ready()
    | None => None
    else error
    end
    consume s

class \nodoc\ _LockstepPipe is _Sender
  let _link: _Link[_CoordControl, _CoordMessage]
  let _out: Array[_Bytes]
  let _ids: Array[USize]
  var _next_id: USize = 0

  new create(
    link': _Link[_CoordControl, _CoordMessage],
    out': Array[_Bytes],
    ids': Array[USize])
  =>
    _link = link'
    _out = out'
    _ids = ids'

  fun ref send(data: Array[ByteSeq] val): net.SendResult =>
    _out.push(_Join(data))
    _next_id = _next_id + 1
    _link.output.accepted(_next_id)
    _ids.push(_next_id)
    net.SendAccepted

  fun ref arm(): Bool => true
  fun ref cancel() => None

class \nodoc\ _LockstepConnPeer is _Peer[_CoordMessage]
  let _pair: _LockstepPair

  new create(pair: _LockstepPair) => _pair = pair

  fun readable(): Bool => _pair.c_req.readable()
  fun defer_drain(): Bool => false

  fun ref received(message: _CoordMessage, bytes: _Bytes) ? =>
    _pair._on_c_received(message)?

  fun ref sent() => _pair._on_c_sent()
  fun ref fail(reason: String) => _pair._on_c_fail(reason)

class \nodoc\ _LockstepListPeer is _Peer[_CoordMessage]
  let _pair: _LockstepPair

  new create(pair: _LockstepPair) => _pair = pair

  fun readable(): Bool => _pair.l_rep.readable()
  fun defer_drain(): Bool => _pair.l_rep.defer_drain()

  fun ref received(message: _CoordMessage, bytes: _Bytes) ? =>
    _pair._on_l_received(message, bytes)?

  fun ref sent() => _pair._on_l_sent()
  fun ref fail(reason: String) => _pair._on_l_fail(reason)

class \nodoc\ _LockstepPair
  let _h: pt.TestHelper
  let _c_codec: _CoordLinkCodec
  let _l_codec: _CoordLinkCodec
  let _gen: _ClusterIdGen
  let c_sess: _ConnectorSession
  let l_sess: _ListenerSession
  embed c_req: _CoordRequests = _CoordRequests
  embed l_rep: _CoordReplies
  embed c_link: _Link[_CoordControl, _CoordMessage]
  embed l_link: _Link[_CoordControl, _CoordMessage]
  embed c_to_l: Array[_Bytes] = Array[_Bytes]
  embed l_to_c: Array[_Bytes] = Array[_Bytes]
  embed _c_ids: Array[USize] = Array[USize]
  embed _l_ids: Array[USize] = Array[USize]
  embed _c_pipe: _LockstepPipe
  embed _l_pipe: _LockstepPipe
  embed sink_out: Array[String] = Array[String]
  var c_failed: (String | None) = None
  var l_failed: (String | None) = None
  var _err: Bool = false

  new create(
    h: pt.TestHelper,
    c_job: _CoordinatedJob,
    l_job: _CoordinatedJob,
    c_sess': _ConnectorSession iso,
    l_sess': _ListenerSession iso,
    strict: Bool,
    gen: _ClusterIdGen)
  =>
    _h = h
    _c_codec = _CoordLinkCodec(c_job)
    _l_codec = _CoordLinkCodec(l_job)
    _gen = gen
    c_sess = consume c_sess'
    l_sess = consume l_sess'
    l_rep = _CoordReplies(strict)
    c_link = _Link[_CoordControl, _CoordMessage](_c_codec, _WatchStub)
    l_link = _Link[_CoordControl, _CoordMessage](_l_codec, _WatchStub)
    _c_pipe = _LockstepPipe(c_link, c_to_l, _c_ids)
    _l_pipe = _LockstepPipe(l_link, l_to_c, _l_ids)

  fun ref _send_c(ctrl: _CoordControl) ? =>
    let bytes = _c_codec.encode(ctrl)?
    if not c_link.output.offer(bytes, _c_pipe) then error end
    c_req.accepted()

  fun ref _send_l(ctrl: _CoordControl) ? =>
    let bytes = _l_codec.encode(ctrl)?
    if not l_link.output.offer(bytes, _l_pipe) then error end
    l_rep.accepted()

  fun ref handshake() ? =>
    let l_state = l_sess.disk_state() as _ListenerDiskState
    _send_l(_CoordHello(l_state))?
    _pump()?

  fun ref _pump() ? =>
    let c_peer = _LockstepConnPeer(this)
    let l_peer = _LockstepListPeer(this)
    while (_c_ids.size() > 0) or (_l_ids.size() > 0) or (c_to_l.size() > 0) or
      (l_to_c.size() > 0)
    do
      if _c_ids.size() > 0 then
        let id = _c_ids.shift()?
        c_link.sent_id(id, c_peer)
        if _err then error end
      end
      if _l_ids.size() > 0 then
        let id = _l_ids.shift()?
        l_link.sent_id(id, l_peer)
        if _err then error end
      end
      if l_to_c.size() > 0 then
        let pkt = l_to_c.shift()?
        if not c_link.stopped then
          c_link.receive(recover iso pkt.clone() end, c_peer)
          if _err then error end
        end
      end
      if c_to_l.size() > 0 then
        let pkt = c_to_l.shift()?
        if not l_link.stopped then
          l_link.receive(recover iso pkt.clone() end, l_peer)
          if _err then error end
        end
      end
    end

  fun ref _on_c_received(message: _CoordMessage) ? =>
    _apply_c(c_req.received(message)?)?

  fun ref _on_c_sent() =>
    try _apply_c(c_req.sent()?)?
    else _err = true
    end

  fun ref _on_c_fail(reason: String) =>
    match \exhaustive\ c_req.reject_reason()
    | let r: String => c_failed = r
    | None => c_failed = reason
    end
    c_link.finish()

  fun ref _on_l_received(message: _CoordMessage, bytes: _Bytes) ? =>
    match \exhaustive\ l_rep.received(message)?
    | _CoordData => _process_listener_data(bytes)?
    | let act: _CoordReplyAction => _apply_l(act)?
    end

  fun ref _on_l_sent() =>
    try _apply_l(l_rep.sent()?)?
    else _err = true
    end

  fun ref _on_l_fail(reason: String) =>
    match \exhaustive\ l_rep.reject_reason()
    | let r: String => l_failed = r
    | None => l_failed = reason
    end
    l_link.finish()

  fun ref _process_listener_data(body: _Bytes) ? =>
    let out = recover iso String end
    match \exhaustive\ l_sess.driver_start(body)
    | let _: _Batch => error
    | let chunks: Array[ByteSeq] val =>
      out.append(String.from_array(_CoordApp.flatten(chunks)))
      if not l_sess.driver_written() then error end
    | None => None
    | let err: String =>
      l_failed = err
      l_link.finish()
      return
    end
    while l_sess.driver_pending() do
      match \exhaustive\ l_sess.driver_resume()
      | let _: _Batch => error
      | let chunks: Array[ByteSeq] val =>
        out.append(String.from_array(_CoordApp.flatten(chunks)))
        if not l_sess.driver_written() then error end
      | None => None
      | let err: String =>
        l_failed = err
        l_link.finish()
        return
      end
    end
    let text: String = consume out
    if text.size() > 0 then sink_out.push(text) end
    _apply_l(
      l_rep.completed(
        l_sess.completed(), l_sess.original_frame(), l_link.output)?)?

  fun ref _apply_c(action: _CoordRequestAction) ? =>
    match \exhaustive\ action
    | let p: _CoordReqPlan =>
      match \exhaustive\ c_sess.begin_plan(p.state, _gen)
      | let _: _ConnPlanReady =>
        _h.assert_true(c_sess.key_counts() is _CountsUnavailable)
        let rmsg = c_sess.persist_handshake_epoch() as _RecoverMsg
        _h.assert_true(c_sess.key_counts() is _CountsUnavailable)
        _apply_c(c_req.plan_ready(rmsg, c_link.output)?)?
      | let _: _ConnPlanRestoring =>
        while true do
          _h.assert_true(c_sess.key_counts() is _CountsUnavailable)
          match \exhaustive\ c_sess.step_restore()
          | _StepProgress => None
          | _StepDone => break
          | let err: String =>
            _apply_c(c_req.plan_rejected(err, c_link.output)?)?
            return
          end
        end
        _h.assert_true(c_sess.key_counts() is _CountsUnavailable)
        let rmsg = c_sess.persist_handshake_epoch() as _RecoverMsg
        _h.assert_true(c_sess.key_counts() is _CountsUnavailable)
        _apply_c(c_req.plan_ready(rmsg, c_link.output)?)?
      | let rej: _PlanReject =>
        _apply_c(c_req.plan_rejected(rej.reason, c_link.output)?)?
      | let err: String =>
        _apply_c(c_req.plan_rejected(err, c_link.output)?)?
      end
    | let s: _CoordReqSend => _send_c(s.control)?
    | let rp: _CoordReqReplace => _send_c(rp.control)?
    | let sc: _CoordReqSchedule => _send_c(sc.control)?
    | let cf: _CoordReqConfirm => _send_c(cf.control)?
    | _CoordReqOpenInput =>
      match c_sess.confirm_peer_ready()
      | let err: String =>
        c_failed = err
        c_link.finish()
        return
      end
      _apply_c(c_req.ready()?)?
    | let pr: _CoordReqPreparedReady =>
      match c_sess.begin_local_commit(pr.cp_id, pr.digest)
      | let err: String =>
        c_failed = err
        c_link.finish()
        return
      end
      while true do
        match \exhaustive\ c_sess.step_local_commit()
        | _StepProgress => None
        | (_, _) => break
        | let err: String =>
          c_failed = err
          c_link.finish()
          return
        end
      end
      _apply_c(c_req.local_committed(c_link.output)?)?
    | let cd: _CoordReqCommittedDone =>
      match c_sess.finish_commit(cd.cp_id)
      | let err: String =>
        c_failed = err
        c_link.finish()
      end
    | let rj: _CoordReqRemoteReject =>
      c_failed = rj.reason
      c_link.finish()
    | let cr: _CoordReqCloseAfterReject =>
      c_failed = cr.reason
    | _CoordReqStarted | _CoordReqSilence | _CoordReqRelease
    | _CoordReqWaitDrain | _CoordReqClosePeer | None => None
    end

  fun ref _apply_l(action: _CoordReplyAction) ? =>
    match \exhaustive\ action
    | let v: _CoordRepValidate =>
      match \exhaustive\ l_sess.begin_recovery(v.msg)
      | let _: _ListRecoveryReady =>
        l_rep.start_recovery()?
        _apply_l(l_rep.restored()?)?
      | let _: _ListRecoveryRestoring =>
        l_rep.start_recovery()?
        while true do
          _h.assert_true(l_sess.key_counts() is _CountsUnavailable)
          match \exhaustive\ l_sess.step_restore()
          | _StepProgress => None
          | _StepDone => break
          | let err: String =>
            _apply_l(l_rep.reject(err, l_link.output)?)?
            return
          end
        end
        _apply_l(l_rep.restored()?)?
      | let rej: _PlanReject =>
        _apply_l(l_rep.reject(rej.reason, l_link.output)?)?
      | let err: String =>
        _apply_l(l_rep.reject(err, l_link.output)?)?
      end
    | _CoordRepOpenSink =>
      _h.assert_true(l_sess.key_counts() is _CountsUnavailable)
      match l_sess.persist_epoch()
      | let err: String =>
        l_failed = err
        l_link.finish()
        return
      end
      _apply_l(l_rep.connected(l_link.output)?)?
    | let pr: _CoordRepPrepare =>
      match \exhaustive\ l_sess.begin_prepare(pr.cp_id, pr.position)
      | None => None
      | _DriverBusy =>
        l_failed = "driver busy"
        l_link.finish()
        return
      | let err: String =>
        l_failed = err
        l_link.finish()
        return
      end
      var dig: _Bytes = _DigestBytes.zero()
      while true do
        match \exhaustive\ l_sess.step_prepare()
        | _StepProgress => None
        | (_, let d: _Bytes) =>
          dig = d
          break
        | let err: String =>
          l_failed = err
          l_link.finish()
          return
        end
      end
      _apply_l(l_rep.prepared(pr.cp_id, dig, l_link.output)?)?
    | let cm: _CoordRepCommit =>
      match \exhaustive\ l_sess.commit_prepared(cm.cp_id)
      | None => _apply_l(l_rep.committed(cm.cp_id, l_link.output)?)?
      | let err: String =>
        l_failed = err
        l_link.finish()
      end
    | _CoordRepEnd =>
      _apply_l(l_rep.drained(l_link.output.idle())?)?
    | let s: _CoordRepSend => _send_l(s.control)?
    | let rp: _CoordRepReplace => _send_l(rp.control)?
    | let sc: _CoordRepSchedule => _send_l(sc.control)?
    | let rj: _CoordRepRemoteReject =>
      l_failed = rj.reason
      l_link.finish()
    | let cr: _CoordRepCloseAfterReject =>
      l_failed = cr.reason
    | _CoordRepPeerBusy | _CoordRepSilence | _CoordRepStarted
    | _CoordRepWaitConfirm | _CoordRepClosePeer | None => None
    end

  fun ref send_frame(payload: String) ? =>
    match \exhaustive\ c_sess.driver_start(payload.array())
    | let _: _Batch => error
    | let chunks: Array[ByteSeq] val =>
      _ship_transfer(chunks)?
      if not c_sess.driver_written() then error end
    | None => None
    | let err: String =>
      c_failed = err
      c_link.finish()
      return
    end
    while c_sess.driver_pending() do
      match \exhaustive\ c_sess.driver_resume()
      | let _: _Batch => error
      | let chunks: Array[ByteSeq] val =>
        _ship_transfer(chunks)?
        if not c_sess.driver_written() then error end
      | None => None
      | let err: String =>
        c_failed = err
        c_link.finish()
        return
      end
    end

  fun ref _ship_transfer(chunks: Array[ByteSeq] val) ? =>
    c_req.write()?
    if not c_link.output.offer(chunks, _c_pipe) then error end
    _pump()?

  fun ref checkpoint() ? =>
    (let cp_id, let pos) = c_sess.begin_prepare() as (U64, U64)
    _apply_c(c_req.prepare(cp_id, pos)?)?
    _pump()?

  fun ref finish_stream() ? =>
    if c_sess.has_unsaved_work() then checkpoint()? end
    match c_sess.driver_close()
    | let err: String =>
      c_failed = err
      c_link.finish()
      return
    end
    _apply_c(c_req.drain(c_sess.completed())?)?
    _pump()?

  fun ref dispose() =>
    c_link.finish()
    l_link.finish()
    c_sess.dispose()
    l_sess.dispose()

class \nodoc\ iso _TestCoordLockstep is pt.UnitTest
  fun name(): String => "coord/lockstep"

  fun apply(h: pt.TestHelper) ? =>
    let auth = files.FileAuth(h.env.root)
    let cid: _Bytes = recover val Array[U8].init(0xA5, 16) end
    let gen = _FixedClusterGen(cid)
    _test_strict_and_nonstrict(h, auth, gen)?
    _test_stale_frame_rejected_before_stages(h, auth, gen)?
    _test_mid_handshake_fresh(h, auth, cid, gen)?
    _test_discard_prepared_and_fresh(h, auth, gen)?
    _test_restore_and_roll_forward(h, auth, gen)?
    _test_reject_job_mismatch(h, auth, gen)?
    _test_reject_stale_epoch(h, auth, cid, gen)?
    _test_reject_cluster_mismatch(h, auth, cid, gen)?
    _test_reject_corrupt_connector_current(h, auth, gen)?
    _test_reject_corrupt_prepared(h, auth, gen)?
    _test_session_validation_and_cleanup(h, auth, cid, gen)?
    _test_session_hooks_and_mid_dispose(h, auth, cid, gen)?

  fun _test_strict_and_nonstrict(
    h: pt.TestHelper,
    auth: files.FileAuth,
    gen: _ClusterIdGen)
    ?
  =>
    let app = _CoordApp.two_keyed()
    (let cj, let cspec) =
      app._coordinated_bundle("App", "rev/1", _CoordConnectorRole, 4, 3)
        as (_CoordinatedJob, _CoordinatedSpec)
    (let lj, let lspec) =
      app._coordinated_bundle("App", "rev/1", _CoordListenerRole, 4, 3)
        as (_CoordinatedJob, _CoordinatedSpec)
    let dc = files.FilePath.mkdtemp(auth, "fitz-ls-c-")?
    let dl = files.FilePath.mkdtemp(auth, "fitz-ls-l-")?
    h.dispose_when_done(_RemoveDir(dc))
    h.dispose_when_done(_RemoveDir(dl))
    let pair =
      _LockstepPair(
        h,
        cj,
        lj,
        _open_c(dc, cspec, 4)?,
        _open_l(dl, lspec)?,
        true,
        gen)
    try
      pair.handshake()?
      h.assert_true(pair.c_failed is None)
      h.assert_true(pair.l_failed is None)
      h.assert_eq[U64](1, pair.c_sess.active_epoch())
      h.assert_eq[U64](1, pair.l_sess.active_epoch())
      for w in ["a"; "b"; "a"; "c"].values() do
        pair.send_frame(w)?
      end
      h.assert_true(pair.c_sess.should_checkpoint())
      pair.checkpoint()?
      h.assert_eq[U64](1, pair.c_sess.last_cp_id())
      h.assert_eq[U64](4, pair.c_sess.last_saved())
      h.assert_eq[U64](1, pair.l_sess.last_cp_id())
      h.assert_eq[U64](4, pair.l_sess.last_saved())
      pair.send_frame("a")?
      pair.send_frame("d")?
      pair.finish_stream()?
      h.assert_true(pair.c_req.confirmed())
      h.assert_true(pair.l_rep.confirmed())
      h.assert_eq[U64](2, pair.c_sess.last_cp_id())
      h.assert_eq[U64](6, pair.c_sess.last_saved())
      h.assert_array_eq[String](
        ["a:1=10"; "b:1=10"; "a:2=10"; "c:1=10"; "a:3=10"; "d:1=10"],
        pair.sink_out)
    else error
    then
      pair.dispose()
    end

    let ns_app = _CoordApp.filtered_keyed()
    (let ncj, let ncspec) =
      ns_app._coordinated_bundle("App", "rev/1", _CoordConnectorRole, 2, 2)
        as (_CoordinatedJob, _CoordinatedSpec)
    (let nlj, let nlspec) =
      ns_app._coordinated_bundle("App", "rev/1", _CoordListenerRole, 2, 2)
        as (_CoordinatedJob, _CoordinatedSpec)
    let ndc = files.FilePath.mkdtemp(auth, "fitz-ls-nsc-")?
    let ndl = files.FilePath.mkdtemp(auth, "fitz-ls-nsl-")?
    h.dispose_when_done(_RemoveDir(ndc))
    h.dispose_when_done(_RemoveDir(ndl))
    let npair =
      _LockstepPair(
        h,
        ncj,
        nlj,
        _open_c(ndc, ncspec, 2)?,
        _open_l(ndl, nlspec)?,
        false,
        gen)
    try
      npair.handshake()?
      npair.send_frame("alpha")?
      npair.send_frame("beta")?
      npair.checkpoint()?
      npair.send_frame("")?
      npair.finish_stream()?
      h.assert_true(npair.c_req.confirmed())
      h.assert_true(npair.l_rep.confirmed())
      h.assert_eq[U64](2, npair.c_sess.last_cp_id())
      h.assert_eq[U64](3, npair.c_sess.last_saved())
      h.assert_array_eq[String](["alpha=10"; "beta=10"], npair.sink_out)
    else error
    then
      npair.dispose()
    end

  fun _test_stale_frame_rejected_before_stages(
    h: pt.TestHelper,
    auth: files.FileAuth,
    gen: _ClusterIdGen)
    ?
  =>
    let ns_app = _CoordApp.filtered_keyed()
    (let ncj, let ncspec) =
      ns_app._coordinated_bundle("App", "rev/1", _CoordConnectorRole, 2, 2)
        as (_CoordinatedJob, _CoordinatedSpec)
    (let nlj, let nlspec) =
      ns_app._coordinated_bundle("App", "rev/1", _CoordListenerRole, 2, 2)
        as (_CoordinatedJob, _CoordinatedSpec)
    let ndc = files.FilePath.mkdtemp(auth, "fitz-ls-flc-")?
    let ndl = files.FilePath.mkdtemp(auth, "fitz-ls-fll-")?
    h.dispose_when_done(_RemoveDir(ndc))
    h.dispose_when_done(_RemoveDir(ndl))
    let pair =
      _LockstepPair(
        h,
        ncj,
        nlj,
        _open_c(ndc, ncspec, 2)?,
        _open_l(ndl, nlspec)?,
        false,
        gen)
    try
      pair.handshake()?
      pair.send_frame("alpha")?
      pair.send_frame("")?
      pair.checkpoint()?
      h.assert_eq[U64](2, pair.l_sess.last_saved())
      h.assert_eq[U64](1, pair.l_sess.original_frame())
      h.assert_eq[USize](1, pair.sink_out.size())

      let tx2 = _Transfer.for_epoch(1)?
      tx2([as ByteSeq: "skip"], 1)
      let seq2_pkt = tx2([as ByteSeq: "alpha"], 2) as Array[ByteSeq] val
      let seq2_body = _CoordApp.strip_prefix(seq2_pkt)?
      match pair.l_sess.driver_start(seq2_body)
      | let err: String => h.assert_true(err.contains("peer / invalid frame"))
      else h.fail("stale frame was not rejected before stage execution")
      end
    else error
    then
      pair.dispose()
    end

    let ndc2 = files.FilePath.mkdtemp(auth, "fitz-ls-flc2-")?
    let ndl2 = files.FilePath.mkdtemp(auth, "fitz-ls-fll2-")?
    h.dispose_when_done(_RemoveDir(ndc2))
    h.dispose_when_done(_RemoveDir(ndl2))
    let pair2 =
      _LockstepPair(
        h,
        ncj,
        nlj,
        _open_c(ndc2, ncspec, 2)?,
        _open_l(ndl2, nlspec)?,
        false,
        gen)
    try
      pair2.handshake()?
      pair2.send_frame("alpha")?
      pair2.send_frame("")?
      pair2.checkpoint()?
      pair2.send_frame("alpha")?
      h.assert_array_eq[String](["alpha=10"; "alpha=20"], pair2.sink_out)
    else error
    then
      pair2.dispose()
    end

  fun _test_mid_handshake_fresh(
    h: pt.TestHelper,
    auth: files.FileAuth,
    cid: _Bytes,
    gen: _ClusterIdGen)
    ?
  =>
    let app = _CoordApp.two_keyed()
    (let cj, let cspec) =
      app._coordinated_bundle("App", "rev/1", _CoordConnectorRole, 2, 3)
        as (_CoordinatedJob, _CoordinatedSpec)
    (let lj, let lspec) =
      app._coordinated_bundle("App", "rev/1", _CoordListenerRole, 2, 3)
        as (_CoordinatedJob, _CoordinatedSpec)
    let dc1 = files.FilePath.mkdtemp(auth, "fitz-ls-r1c-")?
    let dl1 = files.FilePath.mkdtemp(auth, "fitz-ls-r1l-")?
    h.dispose_when_done(_RemoveDir(dc1))
    h.dispose_when_done(_RemoveDir(dl1))
    let cs_pre = _CoordinatedStorage.open(dc1, cspec) as _CoordinatedStore
    h.assert_true(cs_pre.write_epoch(cid, 1, 0) is None)
    cs_pre.dispose()
    let p1 =
      _LockstepPair(
        h, cj, lj, _open_c(dc1, cspec, 2)?, _open_l(dl1, lspec)?, true, gen)
    try
      p1.handshake()?
      h.assert_eq[U64](2, p1.c_sess.active_epoch())
      h.assert_eq[U64](2, p1.l_sess.active_epoch())
      h.assert_eq[U64](0, p1.c_sess.last_cp_id())
    else error
    then
      p1.dispose()
    end

  fun _test_discard_prepared_and_fresh(
    h: pt.TestHelper,
    auth: files.FileAuth,
    gen: _ClusterIdGen)
    ?
  =>
    let app = _CoordApp.two_keyed()
    (let cj, let cspec) =
      app._coordinated_bundle("App", "rev/1", _CoordConnectorRole, 2, 3)
        as (_CoordinatedJob, _CoordinatedSpec)
    (let lj, let lspec) =
      app._coordinated_bundle("App", "rev/1", _CoordListenerRole, 2, 3)
        as (_CoordinatedJob, _CoordinatedSpec)
    let dc2 = files.FilePath.mkdtemp(auth, "fitz-ls-r2c-")?
    let dl2 = files.FilePath.mkdtemp(auth, "fitz-ls-r2l-")?
    h.dispose_when_done(_RemoveDir(dc2))
    h.dispose_when_done(_RemoveDir(dl2))
    let p2a =
      _LockstepPair(
        h, cj, lj, _open_c(dc2, cspec, 2)?, _open_l(dl2, lspec)?, true, gen)
    try
      p2a.handshake()?
      p2a.send_frame("x,a")?
      h.assert_true(p2a.l_sess.begin_prepare(1, 1) is None)
      while true do
        match p2a.l_sess.step_prepare()
        | _StepProgress => None
        | (_, _) => break
        else error
        end
      end
    else error
    then
      p2a.dispose()
    end
    h.assert_true(files.FilePath.from(dl2, "prepared", dl2.caps)?.exists())

    let p2b =
      _LockstepPair(
        h, cj, lj, _open_c(dc2, cspec, 2)?, _open_l(dl2, lspec)?, true, gen)
    try
      p2b.handshake()?
      h.assert_eq[U64](2, p2b.c_sess.active_epoch())
      h.assert_eq[U64](0, p2b.c_sess.last_saved())
      h.assert_false(files.FilePath.from(dl2, "prepared", dl2.caps)?.exists())
      p2b.send_frame("x,a")?
      h.assert_array_eq[String](["x=10a:1=10"], p2b.sink_out)
    else error
    then
      p2b.dispose()
    end

  fun _test_restore_and_roll_forward(
    h: pt.TestHelper,
    auth: files.FileAuth,
    gen: _ClusterIdGen)
    ?
  =>
    let app = _CoordApp.two_keyed()
    (let cj, let cspec) =
      app._coordinated_bundle("App", "rev/1", _CoordConnectorRole, 2, 3)
        as (_CoordinatedJob, _CoordinatedSpec)
    (let lj, let lspec) =
      app._coordinated_bundle("App", "rev/1", _CoordListenerRole, 2, 3)
        as (_CoordinatedJob, _CoordinatedSpec)
    let dc3 = files.FilePath.mkdtemp(auth, "fitz-ls-r3c-")?
    let dl3 = files.FilePath.mkdtemp(auth, "fitz-ls-r3l-")?
    h.dispose_when_done(_RemoveDir(dc3))
    h.dispose_when_done(_RemoveDir(dl3))
    let p3a =
      _LockstepPair(
        h, cj, lj, _open_c(dc3, cspec, 2)?, _open_l(dl3, lspec)?, true, gen)
    try
      p3a.handshake()?
      p3a.send_frame("x,a")?
      p3a.send_frame("x,a")?
      h.assert_array_eq[String](["x=10a:1=10"; "x=20a:2=10"], p3a.sink_out)
      p3a.checkpoint()?
    else error
    then
      p3a.dispose()
    end

    let p3b =
      _LockstepPair(
        h, cj, lj, _open_c(dc3, cspec, 2)?, _open_l(dl3, lspec)?, true, gen)
    try
      h.assert_true(p3b.c_sess.key_counts() is _CountsUnavailable)
      h.assert_true(p3b.l_sess.key_counts() is _CountsUnavailable)
      p3b.handshake()?
      h.assert_array_eq[USize]([1], p3b.c_sess.key_counts() as Array[USize] val)
      h.assert_array_eq[USize]([3], p3b.l_sess.key_counts() as Array[USize] val)
      h.assert_eq[U64](2, p3b.c_sess.active_epoch())
      h.assert_eq[U64](2, p3b.c_sess.last_saved())
      p3b.send_frame("x,a")?
      h.assert_array_eq[String](["x=30a:3=10"], p3b.sink_out)
      h.assert_true(p3b.l_sess.begin_prepare(2, 3) is None)
      while true do
        match p3b.l_sess.step_prepare()
        | _StepProgress => None
        | (_, _) => break
        else error
        end
      end
    else error
    then
      p3b.dispose()
    end
    h.assert_true(files.FilePath.from(dl3, "prepared", dl3.caps)?.exists())

    let p3c =
      _LockstepPair(
        h, cj, lj, _open_c(dc3, cspec, 2)?, _open_l(dl3, lspec)?, true, gen)
    try
      p3c.handshake()?
      h.assert_eq[U64](3, p3c.c_sess.active_epoch())
      h.assert_eq[U64](2, p3c.c_sess.last_saved())
      h.assert_false(files.FilePath.from(dl3, "prepared", dl3.caps)?.exists())
      p3c.send_frame("x,a")?
      h.assert_array_eq[String](["x=30a:3=10"], p3c.sink_out)
      h.assert_array_eq[USize]([4], p3c.l_sess.key_counts() as Array[USize] val)
      h.assert_true(p3c.l_sess.begin_prepare(2, 3) is None)
      var d2: _Bytes = _DigestBytes.zero()
      while true do
        h.assert_array_eq[USize](
          [4], p3c.l_sess.key_counts() as Array[USize] val)
        match p3c.l_sess.step_prepare()
        | _StepProgress => None
        | (_, let d: _Bytes) =>
          d2 = d
          break
        else error
        end
      end
      (let c_cp, let c_pos) = p3c.c_sess.begin_prepare() as (U64, U64)
      h.assert_array_eq[USize]([4], p3c.l_sess.key_counts() as Array[USize] val)
      h.assert_array_eq[USize]([1], p3c.c_sess.key_counts() as Array[USize] val)
      h.assert_eq[U64](2, c_cp)
      h.assert_eq[U64](3, c_pos)
      h.assert_true(p3c.c_sess.begin_local_commit(2, d2) is None)
      while true do
        h.assert_array_eq[USize](
          [1], p3c.c_sess.key_counts() as Array[USize] val)
        match p3c.c_sess.step_local_commit()
        | _StepProgress => None
        | (_, _) => break
        else error
        end
      end
      h.assert_array_eq[USize]([1], p3c.c_sess.key_counts() as Array[USize] val)
    else error
    then
      p3c.dispose()
    end
    h.assert_true(p3c.c_sess.key_counts() is _CountsUnavailable)
    h.assert_true(p3c.l_sess.key_counts() is _CountsUnavailable)

    let p3d =
      _LockstepPair(
        h, cj, lj, _open_c(dc3, cspec, 2)?, _open_l(dl3, lspec)?, true, gen)
    try
      p3d.handshake()?
      h.assert_eq[U64](4, p3d.c_sess.active_epoch())
      h.assert_eq[U64](2, p3d.c_sess.last_cp_id())
      h.assert_eq[U64](3, p3d.c_sess.last_saved())
      h.assert_eq[U64](2, p3d.l_sess.last_cp_id())
      h.assert_eq[U64](3, p3d.l_sess.last_saved())
      p3d.send_frame("x,a")?
      h.assert_array_eq[String](["x=40a:4=10"], p3d.sink_out)
      p3d.finish_stream()?
      h.assert_true(p3d.c_req.confirmed())
      h.assert_true(p3d.l_rep.confirmed())
    else error
    then
      p3d.dispose()
    end

  fun _test_reject_job_mismatch(
    h: pt.TestHelper,
    auth: files.FileAuth,
    gen: _ClusterIdGen)
    ?
  =>
    let app = _CoordApp.two_keyed()
    (let cj1, let cspec1) =
      app._coordinated_bundle("App", "rev/1", _CoordConnectorRole, 2, 3)
        as (_CoordinatedJob, _CoordinatedSpec)
    (let lj2, let lspec2) =
      app._coordinated_bundle("App", "rev/2", _CoordListenerRole, 2, 3)
        as (_CoordinatedJob, _CoordinatedSpec)
    let dm_c = files.FilePath.mkdtemp(auth, "fitz-rej-mc-")?
    let dm_l = files.FilePath.mkdtemp(auth, "fitz-rej-ml-")?
    h.dispose_when_done(_RemoveDir(dm_c))
    h.dispose_when_done(_RemoveDir(dm_l))
    let pm =
      _LockstepPair(
        h,
        cj1,
        lj2,
        _open_c(dm_c, cspec1, 2)?,
        _open_l(dm_l, lspec2)?,
        true,
        gen)
    try
      pm.handshake()?
      h.assert_eq[String]("peer / job mismatch", pm.c_failed as String)
      h.assert_eq[String]("peer / job mismatch", pm.l_failed as String)
    else error
    then
      pm.dispose()
    end
    h.assert_false(files.FilePath.from(dm_c, "epoch", dm_c.caps)?.exists())
    h.assert_false(files.FilePath.from(dm_l, "epoch", dm_l.caps)?.exists())

  fun _test_reject_stale_epoch(
    h: pt.TestHelper,
    auth: files.FileAuth,
    cid: _Bytes,
    gen: _ClusterIdGen)
    ?
  =>
    let app = _CoordApp.two_keyed()
    (let cj1, let cspec1) =
      app._coordinated_bundle("App", "rev/1", _CoordConnectorRole, 2, 3)
        as (_CoordinatedJob, _CoordinatedSpec)
    (let lj1, let lspec1) =
      app._coordinated_bundle("App", "rev/1", _CoordListenerRole, 2, 3)
        as (_CoordinatedJob, _CoordinatedSpec)
    let ds_c = files.FilePath.mkdtemp(auth, "fitz-rej-sc-")?
    let ds_l = files.FilePath.mkdtemp(auth, "fitz-rej-sl-")?
    h.dispose_when_done(_RemoveDir(ds_c))
    h.dispose_when_done(_RemoveDir(ds_l))
    let cs_s = _CoordinatedStorage.open(ds_c, cspec1) as _CoordinatedStore
    h.assert_true(cs_s.write_epoch(cid, 2, 2) is None)
    cs_s.dispose()
    let ls_s = _CoordinatedStorage.open(ds_l, lspec1) as _CoordinatedStore
    h.assert_true(ls_s.write_epoch(cid, 1, 0) is None)
    ls_s.dispose()
    let ps =
      _LockstepPair(
        h,
        cj1,
        lj1,
        _open_c(ds_c, cspec1, 2)?,
        _open_l(ds_l, lspec1)?,
        true,
        gen)
    try
      ps.handshake()?
      h.assert_true((ps.c_failed as String).contains("stale epoch"))
      h.assert_true((ps.l_failed as String).contains("stale epoch"))
    else error
    then
      ps.dispose()
    end
    let cs_chk = _CoordinatedStorage.open(ds_c, cspec1) as _CoordinatedStore
    h.assert_eq[U64](2, (cs_chk.epoch_record() as _EpochRecord).epoch)
    cs_chk.dispose()
    let ls_chk = _CoordinatedStorage.open(ds_l, lspec1) as _CoordinatedStore
    h.assert_eq[U64](1, (ls_chk.epoch_record() as _EpochRecord).epoch)
    ls_chk.dispose()

  fun _test_reject_cluster_mismatch(
    h: pt.TestHelper,
    auth: files.FileAuth,
    cid: _Bytes,
    gen: _ClusterIdGen)
    ?
  =>
    let app = _CoordApp.two_keyed()
    (let cj1, let cspec1) =
      app._coordinated_bundle("App", "rev/1", _CoordConnectorRole, 2, 3)
        as (_CoordinatedJob, _CoordinatedSpec)
    (let lj1, let lspec1) =
      app._coordinated_bundle("App", "rev/1", _CoordListenerRole, 2, 3)
        as (_CoordinatedJob, _CoordinatedSpec)
    let dx_c = files.FilePath.mkdtemp(auth, "fitz-rej-xc-")?
    let dx_l = files.FilePath.mkdtemp(auth, "fitz-rej-xl-")?
    h.dispose_when_done(_RemoveDir(dx_c))
    h.dispose_when_done(_RemoveDir(dx_l))
    let cid2: _Bytes = recover val Array[U8].init(0xB6, 16) end
    let cs_x = _CoordinatedStorage.open(dx_c, cspec1) as _CoordinatedStore
    h.assert_true(cs_x.write_epoch(cid, 1, 1) is None)
    cs_x.dispose()
    let ls_x = _CoordinatedStorage.open(dx_l, lspec1) as _CoordinatedStore
    h.assert_true(ls_x.write_epoch(cid2, 1, 0) is None)
    ls_x.dispose()
    let px =
      _LockstepPair(
        h,
        cj1,
        lj1,
        _open_c(dx_c, cspec1, 2)?,
        _open_l(dx_l, lspec1)?,
        true,
        gen)
    try
      px.handshake()?
      h.assert_true((px.c_failed as String).contains("cluster mismatch"))
      h.assert_true((px.l_failed as String).contains("cluster mismatch"))
    else error
    then
      px.dispose()
    end
    let cs_xc = _CoordinatedStorage.open(dx_c, cspec1) as _CoordinatedStore
    h.assert_eq[U64](1, (cs_xc.epoch_record() as _EpochRecord).epoch)
    cs_xc.dispose()

  fun _test_reject_corrupt_connector_current(
    h: pt.TestHelper,
    auth: files.FileAuth,
    gen: _ClusterIdGen)
    ?
  =>
    let app = _CoordApp.two_keyed()
    (let cj1, let cspec1) =
      app._coordinated_bundle("App", "rev/1", _CoordConnectorRole, 2, 3)
        as (_CoordinatedJob, _CoordinatedSpec)
    (let lj1, let lspec1) =
      app._coordinated_bundle("App", "rev/1", _CoordListenerRole, 2, 3)
        as (_CoordinatedJob, _CoordinatedSpec)
    let dcc = files.FilePath.mkdtemp(auth, "fitz-rej-cc-")?
    let dcl = files.FilePath.mkdtemp(auth, "fitz-rej-cl-")?
    h.dispose_when_done(_RemoveDir(dcc))
    h.dispose_when_done(_RemoveDir(dcl))
    let pc0 =
      _LockstepPair(
        h, cj1, lj1, _open_c(dcc, cspec1, 2)?, _open_l(dcl, lspec1)?, true, gen)
    try
      pc0.handshake()?
      pc0.send_frame("a")?
      pc0.checkpoint()?
    else error
    then
      pc0.dispose()
    end
    _CoordApp.corrupt_file_tail(files.FilePath.from(dcc, "current", dcc.caps)?)?
    let pc1 =
      _LockstepPair(
        h, cj1, lj1, _open_c(dcc, cspec1, 2)?, _open_l(dcl, lspec1)?, true, gen)
    try
      pc1.handshake()?
      h.assert_true((pc1.c_failed as String).contains("checkpoint / read"))
      h.assert_true((pc1.l_failed as String).contains("checkpoint / read"))
    else error
    then
      pc1.dispose()
    end
    let cs_cc = _CoordinatedStorage.open(dcc, cspec1) as _CoordinatedStore
    h.assert_eq[U64](1, (cs_cc.epoch_record() as _EpochRecord).epoch)
    cs_cc.dispose()
    let ls_cc = _CoordinatedStorage.open(dcl, lspec1) as _CoordinatedStore
    h.assert_eq[U64](1, (ls_cc.epoch_record() as _EpochRecord).epoch)
    ls_cc.dispose()

  fun _test_reject_corrupt_prepared(
    h: pt.TestHelper,
    auth: files.FileAuth,
    gen: _ClusterIdGen)
    ?
  =>
    let app = _CoordApp.two_keyed()
    (let cj1, let cspec1) =
      app._coordinated_bundle("App", "rev/1", _CoordConnectorRole, 2, 3)
        as (_CoordinatedJob, _CoordinatedSpec)
    (let lj1, let lspec1) =
      app._coordinated_bundle("App", "rev/1", _CoordListenerRole, 2, 3)
        as (_CoordinatedJob, _CoordinatedSpec)
    let drc = files.FilePath.mkdtemp(auth, "fitz-rej-rc-")?
    let drl = files.FilePath.mkdtemp(auth, "fitz-rej-rl-")?
    h.dispose_when_done(_RemoveDir(drc))
    h.dispose_when_done(_RemoveDir(drl))
    let pr0 =
      _LockstepPair(
        h, cj1, lj1, _open_c(drc, cspec1, 2)?, _open_l(drl, lspec1)?, true, gen)
    try
      pr0.handshake()?
      pr0.send_frame("a")?
      h.assert_true(pr0.l_sess.begin_prepare(1, 1) is None)
      var dig1: _Bytes = _DigestBytes.zero()
      while true do
        match pr0.l_sess.step_prepare()
        | _StepProgress => None
        | (_, let d: _Bytes) =>
          dig1 = d
          break
        else error
        end
      end
      (let c_cp, _) = pr0.c_sess.begin_prepare() as (U64, U64)
      h.assert_eq[U64](1, c_cp)
      h.assert_true(pr0.c_sess.begin_local_commit(1, dig1) is None)
      while true do
        match pr0.c_sess.step_local_commit()
        | _StepProgress => None
        | (_, _) => break
        else error
        end
      end
    else error
    then
      pr0.dispose()
    end
    _CoordApp.corrupt_file_tail(
      files.FilePath.from(drl, "prepared", drl.caps)?)?
    let pr1 =
      _LockstepPair(
        h, cj1, lj1, _open_c(drc, cspec1, 2)?, _open_l(drl, lspec1)?, true, gen)
    try
      pr1.handshake()?
      h.assert_true((pr1.l_failed as String).contains("checkpoint / read"))
      h.assert_true((pr1.c_failed as String).contains("checkpoint / read"))
    else error
    then
      pr1.dispose()
    end
    let cs_rc = _CoordinatedStorage.open(drc, cspec1) as _CoordinatedStore
    let c_ep = cs_rc.epoch_record() as _EpochRecord
    h.assert_eq[U64](2, c_ep.epoch)
    h.assert_eq[U64](1, c_ep.min_peer_epoch)
    cs_rc.dispose()
    let ls_rc = _CoordinatedStorage.open(drl, lspec1) as _CoordinatedStore
    h.assert_eq[U64](1, (ls_rc.epoch_record() as _EpochRecord).epoch)
    h.assert_true(ls_rc.prepared_meta() isnt None)
    h.assert_true(ls_rc.current_meta() is None)
    ls_rc.dispose()

  fun _test_session_validation_and_cleanup(
    h: pt.TestHelper,
    auth: files.FileAuth,
    cid: _Bytes,
    gen: _ClusterIdGen)
    ?
  =>
    let app = _CoordApp.two_keyed()
    let cspec =
      app._coordinated_spec("App", "rev/1", _CoordConnectorRole, 3)
        as _CoordinatedSpec
    let lspec =
      app._coordinated_spec("App", "rev/1", _CoordListenerRole, 3)
        as _CoordinatedSpec
    let d = files.FilePath.mkdtemp(auth, "fitz-sval-")?
    h.dispose_when_done(_RemoveDir(d))
    _CoordApp.assert_err[_ConnectorSession iso](
      h, _OpenConnectorSession(d, lspec, 1), "wrong worker role")
    _CoordApp.assert_err[_ConnectorSession iso](
      h, _OpenConnectorSession(d, cspec, 0), "invalid checkpoint interval")
    _CoordApp.assert_err[_ConnectorSession iso](
      h, _OpenConnectorSession(d, cspec, 1, 0, 1), "invalid budget")
    _CoordApp.assert_err[_ConnectorSession iso](
      h, _OpenConnectorSession(d, cspec, 1, 1, 0), "invalid budget")
    _CoordApp.assert_err[_ListenerSession iso](
      h, _OpenListenerSession(d, cspec), "wrong worker role")
    _CoordApp.assert_err[_ListenerSession iso](
      h, _OpenListenerSession(d, lspec, 0, 1), "invalid budget")
    _CoordApp.assert_err[_ListenerSession iso](
      h, _OpenListenerSession(d, lspec, 1, 0), "invalid budget")

    let dc = files.FilePath.mkdtemp(auth, "fitz-scln-c-")?
    h.dispose_when_done(_RemoveDir(dc))
    let cs: _ConnectorSession = _open_c(dc, cspec, 2)?
    try
      cs.begin_plan(_ListenerDiskState(None, None, None), gen)
        as _ConnPlanReady
      cs.persist_handshake_epoch() as _RecoverMsg
      h.assert_true(cs.confirm_peer_ready() is None)
      _CoordApp.assert_err[(U64, U64)](
        h, _narrow_prep(cs.begin_prepare())?, "no new frames")
      let out = cs.driver_start("a".array()) as Array[ByteSeq] val
      h.assert_true(out.size() > 0)
      h.assert_true(cs.begin_prepare() is _DriverBusy)
      h.assert_true(cs.driver_written())
      (let cp_id, let pos) = cs.begin_prepare() as (U64, U64)
      h.assert_eq[U64](1, cp_id)
      h.assert_eq[U64](1, pos)
      _CoordApp.assert_err[None](
        h,
        cs.begin_local_commit(2, _DigestBytes.zero()),
        "checkpoint id mismatch")
      let cs_re = _CoordinatedStorage.open(dc, cspec) as _CoordinatedStore
      cs_re.dispose()
    else
      cs.dispose()
      error
    end

    let dc_stop = files.FilePath.mkdtemp(auth, "fitz-sstp-c-")?
    h.dispose_when_done(_RemoveDir(dc_stop))
    let cs_stop: _ConnectorSession = _open_c(dc_stop, cspec, 2)?
    try
      cs_stop.begin_plan(_ListenerDiskState(None, None, None), gen)
        as _ConnPlanReady
      cs_stop.persist_handshake_epoch() as _RecoverMsg
      h.assert_true(cs_stop.confirm_peer_ready() is None)
      cs_stop.driver_start("a".array()) as Array[ByteSeq] val
      h.assert_true(cs_stop.driver_written())
      h.assert_true(cs_stop.driver_close() is None)
      _CoordApp.assert_err[(U64, U64)](
        h, _narrow_prep(cs_stop.begin_prepare())?, "driver stopped")
    else error
    then
      cs_stop.dispose()
    end

    let dl = files.FilePath.mkdtemp(auth, "fitz-scln-l-")?
    h.dispose_when_done(_RemoveDir(dl))
    let ls: _ListenerSession = _open_l(dl, lspec)?
    try
      let rej =
        ls.begin_recovery(_RecoverMsg(cid, 0, _ActionFresh)) as _PlanReject
      h.assert_true(rej.reason.size() > 0)
      ls.begin_recovery(_RecoverMsg(cid, 1, _ActionFresh))
        as _ListRecoveryReady
      h.assert_true(ls.persist_epoch() is None)
      let tx = _Transfer.for_epoch(1)?
      let pkt = tx([as ByteSeq: "a:1"], 1) as Array[ByteSeq] val
      let body = _CoordApp.strip_prefix(pkt)?
      h.assert_true(ls.driver_start(body) is None)
      h.assert_true(ls.begin_prepare(1, 1) is _DriverBusy)
      let out = ls.driver_resume() as Array[ByteSeq] val
      h.assert_true(out.size() > 0)
      h.assert_true(ls.driver_written())
      h.assert_true(ls.driver_resume() is None)
      h.assert_true(ls.begin_prepare(1, 1) is None)
      while true do
        match ls.step_prepare()
        | _StepProgress => None
        | (_, _) => break
        else error
        end
      end
      _CoordApp.assert_err[None](
        h, ls.commit_prepared(2), "checkpoint id mismatch")
      let ls_re = _CoordinatedStorage.open(dl, lspec) as _CoordinatedStore
      ls_re.dispose()
    else
      ls.dispose()
      error
    end

  fun _test_session_hooks_and_mid_dispose(
    h: pt.TestHelper,
    auth: files.FileAuth,
    cid: _Bytes,
    gen: _ClusterIdGen)
    ?
  =>
    let app = _CoordApp.two_keyed()
    let cspec =
      app._coordinated_spec("App", "rev/1", _CoordConnectorRole, 3)
        as _CoordinatedSpec
    let lspec =
      app._coordinated_spec("App", "rev/1", _CoordListenerRole, 3)
        as _CoordinatedSpec
    let dig: _Bytes = recover val Array[U8].init(0x77, 32) end
    let short_dig: _Bytes = recover val Array[U8].init(0x77, 31) end

    let d_he = files.FilePath.mkdtemp(auth, "fitz-hk-he-")?
    h.dispose_when_done(_RemoveDir(d_he))
    let c_he: _ConnectorSession =
      _open_c_hooks(d_he, cspec, 1, "after_epoch_write")?
    try
      c_he.begin_plan(_ListenerDiskState(None, None, None), gen)
        as _ConnPlanReady
      _CoordApp.assert_err[_RecoverMsg](
        h, c_he.persist_handshake_epoch(), "injected / after_epoch_write")
      _assert_conn_disposed(h, c_he)
    else
      c_he.dispose()
      error
    end
    (_CoordinatedStorage.open(d_he, cspec) as _CoordinatedStore).dispose()

    let d_cr = files.FilePath.mkdtemp(auth, "fitz-hk-cr-")?
    h.dispose_when_done(_RemoveDir(d_cr))
    let c_cr: _ConnectorSession =
      _open_c_hooks(d_cr, cspec, 1, "after_write")?
    try
      c_cr.begin_plan(_ListenerDiskState(None, None, None), gen)
        as _ConnPlanReady
      c_cr.persist_handshake_epoch() as _RecoverMsg
      h.assert_true(c_cr.confirm_peer_ready() is None)
      c_cr.driver_start("a".array()) as Array[ByteSeq] val
      h.assert_true(c_cr.driver_written())
      c_cr.begin_prepare() as (U64, U64)
      h.assert_true(c_cr.begin_local_commit(1, dig) is None)
      var saw_err = false
      while true do
        match c_cr.step_local_commit()
        | _StepProgress => None
        | let err: String =>
          h.assert_true(err.contains("injected / after_write"))
          saw_err = true
          break
        else error
        end
      end
      h.assert_true(saw_err)
      _assert_conn_disposed(h, c_cr)
    else
      c_cr.dispose()
      error
    end
    (_CoordinatedStorage.open(d_cr, cspec) as _CoordinatedStore).dispose()

    let d_bd = files.FilePath.mkdtemp(auth, "fitz-hk-bd-")?
    h.dispose_when_done(_RemoveDir(d_bd))
    let c_bd: _ConnectorSession = _open_c(d_bd, cspec, 1)?
    try
      c_bd.begin_plan(_ListenerDiskState(None, None, None), gen)
        as _ConnPlanReady
      c_bd.persist_handshake_epoch() as _RecoverMsg
      h.assert_true(c_bd.confirm_peer_ready() is None)
      c_bd.driver_start("a".array()) as Array[ByteSeq] val
      h.assert_true(c_bd.driver_written())
      c_bd.begin_prepare() as (U64, U64)
      _CoordApp.assert_err[None](
        h, c_bd.begin_local_commit(1, short_dig), "invalid checkpoint metadata")
      _assert_conn_disposed(h, c_bd)
    else
      c_bd.dispose()
      error
    end
    (_CoordinatedStorage.open(d_bd, cspec) as _CoordinatedStore).dispose()

    let d_fc = files.FilePath.mkdtemp(auth, "fitz-hk-fc-")?
    h.dispose_when_done(_RemoveDir(d_fc))
    let c_fc: _ConnectorSession = _open_c(d_fc, cspec, 1)?
    try
      c_fc.begin_plan(_ListenerDiskState(None, None, None), gen)
        as _ConnPlanReady
      c_fc.persist_handshake_epoch() as _RecoverMsg
      h.assert_true(c_fc.confirm_peer_ready() is None)
      c_fc.driver_start("a".array()) as Array[ByteSeq] val
      h.assert_true(c_fc.driver_written())
      c_fc.begin_prepare() as (U64, U64)
      h.assert_true(c_fc.begin_local_commit(1, dig) is None)
      while true do
        match c_fc.step_local_commit()
        | _StepProgress => None
        | (_, _) => break
        else error
        end
      end
      _CoordApp.assert_err[U64](
        h, c_fc.finish_commit(9), "checkpoint id mismatch")
      _assert_conn_disposed(h, c_fc)
    else
      c_fc.dispose()
      error
    end
    (_CoordinatedStorage.open(d_fc, cspec) as _CoordinatedStore).dispose()

    let d_le = files.FilePath.mkdtemp(auth, "fitz-hk-le-")?
    h.dispose_when_done(_RemoveDir(d_le))
    let l_le: _ListenerSession =
      _open_l_hooks(d_le, lspec, "after_epoch_write")?
    try
      l_le.begin_recovery(_RecoverMsg(cid, 1, _ActionFresh))
        as _ListRecoveryReady
      _CoordApp.assert_err[None](
        h, l_le.persist_epoch(), "injected / after_epoch_write")
      _assert_list_disposed(h, l_le)
    else
      l_le.dispose()
      error
    end
    (_CoordinatedStorage.open(d_le, lspec) as _CoordinatedStore).dispose()

    let d_lp = files.FilePath.mkdtemp(auth, "fitz-hk-lp-")?
    h.dispose_when_done(_RemoveDir(d_lp))
    let l_lp: _ListenerSession = _open_l_hooks(d_lp, lspec, "after_write")?
    try
      l_lp.begin_recovery(_RecoverMsg(cid, 1, _ActionFresh))
        as _ListRecoveryReady
      h.assert_true(l_lp.persist_epoch() is None)
      _feed_listener_frame(h, l_lp, 1, "a:1")?
      h.assert_true(l_lp.begin_prepare(1, 1) is None)
      var lp_err = false
      while true do
        match l_lp.step_prepare()
        | _StepProgress => None
        | let err: String =>
          h.assert_true(err.contains("injected / after_write"))
          lp_err = true
          break
        else error
        end
      end
      h.assert_true(lp_err)
      _assert_list_disposed(h, l_lp)
    else
      l_lp.dispose()
      error
    end
    (_CoordinatedStorage.open(d_lp, lspec) as _CoordinatedStore).dispose()

    let d_lc = files.FilePath.mkdtemp(auth, "fitz-hk-lc-")?
    h.dispose_when_done(_RemoveDir(d_lc))
    let l_lc: _ListenerSession =
      _open_l_hooks(d_lc, lspec, "after_commit_rename")?
    try
      l_lc.begin_recovery(_RecoverMsg(cid, 1, _ActionFresh))
        as _ListRecoveryReady
      h.assert_true(l_lc.persist_epoch() is None)
      _feed_listener_frame(h, l_lc, 1, "a:1")?
      h.assert_true(l_lc.begin_prepare(1, 1) is None)
      while true do
        match l_lc.step_prepare()
        | _StepProgress => None
        | (_, _) => break
        else error
        end
      end
      _CoordApp.assert_err[None](
        h, l_lc.commit_prepared(1), "injected / after_commit_rename")
      _assert_list_disposed(h, l_lc)
    else
      l_lc.dispose()
      error
    end
    (_CoordinatedStorage.open(d_lc, lspec) as _CoordinatedStore).dispose()

    let d_ld = files.FilePath.mkdtemp(auth, "fitz-hk-ld-")?
    h.dispose_when_done(_RemoveDir(d_ld))
    let l_seed: _ListenerSession = _open_l(d_ld, lspec)?
    try
      l_seed.begin_recovery(_RecoverMsg(cid, 1, _ActionFresh))
        as _ListRecoveryReady
      h.assert_true(l_seed.persist_epoch() is None)
      _feed_listener_frame(h, l_seed, 1, "a:1")?
      h.assert_true(l_seed.begin_prepare(1, 1) is None)
      while true do
        match l_seed.step_prepare()
        | _StepProgress => None
        | (_, _) => break
        else error
        end
      end
    else error
    then
      l_seed.dispose()
    end
    let l_dp: _ListenerSession =
      _open_l_hooks(d_ld, lspec, "after_discard_prepared")?
    _CoordApp.assert_err[(_ListRecoveryReady | _ListRecoveryRestoring
      | _PlanReject)](
      h,
      l_dp.begin_recovery(
        _RecoverMsg(cid, 2, _ActionDiscardPreparedAndFresh)),
      "injected / after_discard_prepared")
    _assert_list_disposed(h, l_dp)
    (_CoordinatedStorage.open(d_ld, lspec) as _CoordinatedStore).dispose()

    let d_md = files.FilePath.mkdtemp(auth, "fitz-hk-md-")?
    h.dispose_when_done(_RemoveDir(d_md))
    let c_md: _ConnectorSession = _open_c(d_md, cspec, 1)?
    try
      c_md.begin_plan(_ListenerDiskState(None, None, None), gen)
        as _ConnPlanReady
      c_md.persist_handshake_epoch() as _RecoverMsg
      h.assert_true(c_md.confirm_peer_ready() is None)
      c_md.driver_start("a".array()) as Array[ByteSeq] val
      h.assert_true(c_md.driver_written())
      c_md.begin_prepare() as (U64, U64)
    else error
    then
      c_md.dispose()
    end
    _assert_conn_disposed(h, c_md)
    (_CoordinatedStorage.open(d_md, cspec) as _CoordinatedStore).dispose()

    let d_mc = files.FilePath.mkdtemp(auth, "fitz-hk-mc-")?
    h.dispose_when_done(_RemoveDir(d_mc))
    let c_mc: _ConnectorSession = _open_c(d_mc, cspec, 1)?
    try
      c_mc.begin_plan(_ListenerDiskState(None, None, None), gen)
        as _ConnPlanReady
      c_mc.persist_handshake_epoch() as _RecoverMsg
      h.assert_true(c_mc.confirm_peer_ready() is None)
      c_mc.driver_start("a".array()) as Array[ByteSeq] val
      h.assert_true(c_mc.driver_written())
      c_mc.begin_prepare() as (U64, U64)
      h.assert_true(c_mc.begin_local_commit(1, dig) is None)
    else error
    then
      c_mc.dispose()
    end
    _assert_conn_disposed(h, c_mc)
    (_CoordinatedStorage.open(d_mc, cspec) as _CoordinatedStore).dispose()

    let d_ml = files.FilePath.mkdtemp(auth, "fitz-hk-ml-")?
    h.dispose_when_done(_RemoveDir(d_ml))
    let l_ml: _ListenerSession = _open_l(d_ml, lspec)?
    try
      l_ml.begin_recovery(_RecoverMsg(cid, 1, _ActionFresh))
        as _ListRecoveryReady
      h.assert_true(l_ml.persist_epoch() is None)
      _feed_listener_frame(h, l_ml, 1, "a:1")?
      h.assert_true(l_ml.begin_prepare(1, 1) is None)
    else error
    then
      l_ml.dispose()
    end
    _assert_list_disposed(h, l_ml)
    (_CoordinatedStorage.open(d_ml, lspec) as _CoordinatedStore).dispose()

    let d_cpr = files.FilePath.mkdtemp(auth, "fitz-hk-cpr-")?
    h.dispose_when_done(_RemoveDir(d_cpr))
    let cpr_hooks: _CoordStoreHooks iso = recover _NthEpochFailHook(2) end
    let c_cpr: _ConnectorSession =
      match \exhaustive\
        _OpenConnectorSession(d_cpr, cspec, 1, 1, 1, consume cpr_hooks)
      | let s: _ConnectorSession iso => consume s
      | let _: String => error
      end
    try
      c_cpr.begin_plan(_ListenerDiskState(None, None, None), gen)
        as _ConnPlanReady
      c_cpr.persist_handshake_epoch() as _RecoverMsg
      _CoordApp.assert_err[None](
        h, c_cpr.confirm_peer_ready(), "nth epoch hook failure")
      _assert_conn_disposed(h, c_cpr)
    else
      c_cpr.dispose()
      error
    end
    (_CoordinatedStorage.open(d_cpr, cspec) as _CoordinatedStore).dispose()

    let d_ren = files.FilePath.mkdtemp(auth, "fitz-hk-ren-")?
    h.dispose_when_done(_RemoveDir(d_ren))
    let c_ren: _ConnectorSession =
      _open_c_hooks(d_ren, cspec, 1, "after_rename")?
    try
      c_ren.begin_plan(_ListenerDiskState(None, None, None), gen)
        as _ConnPlanReady
      c_ren.persist_handshake_epoch() as _RecoverMsg
      h.assert_true(c_ren.confirm_peer_ready() is None)
      c_ren.driver_start("a".array()) as Array[ByteSeq] val
      h.assert_true(c_ren.driver_written())
      c_ren.begin_prepare() as (U64, U64)
      h.assert_true(c_ren.begin_local_commit(1, dig) is None)
      var ren_err = false
      while true do
        match c_ren.step_local_commit()
        | _StepProgress => None
        | let err: String =>
          h.assert_true(err.contains("injected / after_rename"))
          ren_err = true
          break
        else error
        end
      end
      h.assert_true(ren_err)
      _assert_conn_disposed(h, c_ren)
    else
      c_ren.dispose()
      error
    end
    (_CoordinatedStorage.open(d_ren, cspec) as _CoordinatedStore).dispose()

    let d_mrc = files.FilePath.mkdtemp(auth, "fitz-hk-mrc-")?
    let d_mrl = files.FilePath.mkdtemp(auth, "fitz-hk-mrl-")?
    h.dispose_when_done(_RemoveDir(d_mrc))
    h.dispose_when_done(_RemoveDir(d_mrl))
    (let cj, let cspec_b) =
      app._coordinated_bundle("App", "rev/1", _CoordConnectorRole, 1, 3)
        as (_CoordinatedJob, _CoordinatedSpec)
    (let lj, let lspec_b) =
      app._coordinated_bundle("App", "rev/1", _CoordListenerRole, 1, 3)
        as (_CoordinatedJob, _CoordinatedSpec)
    let seed_p =
      _LockstepPair(
        h,
        cj,
        lj,
        _open_c(d_mrc, cspec_b, 1)?,
        _open_l(d_mrl, lspec_b)?,
        true,
        gen)
    try
      seed_p.handshake()?
      seed_p.send_frame("x,a")?
      seed_p.checkpoint()?
    else error
    then
      seed_p.dispose()
    end
    let l_mr: _ListenerSession = _open_l(d_mrl, lspec_b)?
    try
      let l_st = l_mr.disk_state() as _ListenerDiskState
      let c_mr: _ConnectorSession = _open_c(d_mrc, cspec_b, 1)?
      try
        c_mr.begin_plan(l_st, gen) as _ConnPlanRestoring
      else error
      then
        c_mr.dispose()
      end
      _assert_conn_disposed(h, c_mr)
      (_CoordinatedStorage.open(d_mrc, cspec_b) as _CoordinatedStore).dispose()
      let c_mr2: _ConnectorSession = _open_c(d_mrc, cspec_b, 1)?
      var rmsg_mr = _RecoverMsg(cid, 1, _ActionFresh)
      try
        c_mr2.begin_plan(l_st, gen) as _ConnPlanRestoring
        while true do
          match c_mr2.step_restore()
          | _StepProgress => None
          | _StepDone => break
          else error
          end
        end
        rmsg_mr = c_mr2.persist_handshake_epoch() as _RecoverMsg
      else error
      then
        c_mr2.dispose()
      end
      l_mr.begin_recovery(rmsg_mr) as _ListRecoveryRestoring
    else error
    then
      l_mr.dispose()
    end
    _assert_list_disposed(h, l_mr)
    (_CoordinatedStorage.open(d_mrl, lspec_b) as _CoordinatedStore).dispose()

    _test_connector_cp_id_overflow(h, auth, cid, gen, cspec, lspec)?

  fun _test_connector_cp_id_overflow(
    h: pt.TestHelper,
    auth: files.FileAuth,
    cid: _Bytes,
    gen: _ClusterIdGen,
    cspec: _CoordinatedSpec,
    lspec: _CoordinatedSpec)
    ?
  =>
    let max_cp = U64.max_value()
    let d_ovc = files.FilePath.mkdtemp(auth, "fitz-hk-ovc-")?
    let d_ovl = files.FilePath.mkdtemp(auth, "fitz-hk-ovl-")?
    h.dispose_when_done(_RemoveDir(d_ovc))
    h.dispose_when_done(_RemoveDir(d_ovl))

    let ls_s = _CoordinatedStorage.open(d_ovl, lspec) as _CoordinatedStore
    h.assert_true(ls_s.write_epoch(cid, 1, 0) is None)
    ls_s.dispose()
    let l_cap = _CaptureImage
    let lw =
      _Image.writer_v2(
        l_cap,
        lspec.description,
        lspec.limits,
        _ImageMeta(max_cp, 1, 1, _DigestBytes.zero()),
        _CoordListenerRole) as _ImageWriter
    h.assert_true(lw.section(0) is None)
    h.assert_true(lw.finish() is None)
    let l_dig = lw.digest() as _Bytes
    let l_bytes: _Bytes = l_cap.bytes.clone()
    _CoordApp.write_raw(
      files.FilePath.from(d_ovl, "current", d_ovl.caps)?, l_bytes)?

    let cs_s = _CoordinatedStorage.open(d_ovc, cspec) as _CoordinatedStore
    h.assert_true(cs_s.write_epoch(cid, 1, 1) is None)
    cs_s.dispose()
    let c_cap = _CaptureImage
    let cw =
      _Image.writer_v2(
        c_cap,
        cspec.description,
        cspec.limits,
        _ImageMeta(max_cp, 1, 1, l_dig),
        _CoordConnectorRole) as _ImageWriter
    h.assert_true(cw.section(0) is None)
    h.assert_true(cw.finish() is None)
    let c_bytes: _Bytes = c_cap.bytes.clone()
    _CoordApp.write_raw(
      files.FilePath.from(d_ovc, "current", d_ovc.caps)?, c_bytes)?

    let l_ov: _ListenerSession = _open_l(d_ovl, lspec)?
    let l_state =
      try l_ov.disk_state() as _ListenerDiskState
      else
        l_ov.dispose()
        error
      end
    l_ov.dispose()
    let c_ov: _ConnectorSession = _open_c(d_ovc, cspec, 1)?
    try
      c_ov.begin_plan(l_state, gen) as _ConnPlanRestoring
      while true do
        match c_ov.step_restore()
        | _StepProgress => None
        | _StepDone => break
        else error
        end
      end
      c_ov.persist_handshake_epoch() as _RecoverMsg
      h.assert_true(c_ov.confirm_peer_ready() is None)
      h.assert_eq[U64](max_cp, c_ov.last_cp_id())
      c_ov.driver_start("b".array()) as Array[ByteSeq] val
      h.assert_true(c_ov.driver_written())
      _CoordApp.assert_err[(U64, U64)](
        h, _narrow_prep(c_ov.begin_prepare())?, "checkpoint id overflow")
      h.assert_true(c_ov.driver_close() is None)
    else error
    then
      c_ov.dispose()
    end

  fun _feed_listener_frame(
    h: pt.TestHelper,
    ls: _ListenerSession,
    frame: U64,
    text: String)
    ?
  =>
    let tx = _Transfer.for_epoch(1)?
    let pkt = tx([as ByteSeq: text], frame) as Array[ByteSeq] val
    let body = _CoordApp.strip_prefix(pkt)?
    h.assert_true(ls.driver_start(body) is None)
    let out = ls.driver_resume() as Array[ByteSeq] val
    h.assert_true(out.size() > 0)
    h.assert_true(ls.driver_written())
    h.assert_true(ls.driver_resume() is None)

  fun _assert_conn_disposed(h: pt.TestHelper, cs: _ConnectorSession) =>
    h.assert_eq[U64](0, cs.active_epoch())
    h.assert_true(cs.cluster_id() is None)

  fun _assert_list_disposed(h: pt.TestHelper, ls: _ListenerSession) =>
    h.assert_eq[U64](0, ls.active_epoch())
    h.assert_true(ls.cluster_id() is None)
    _CoordApp.assert_err[_ListenerDiskState](
      h, ls.disk_state(), "invalid session state")

  fun _narrow_prep(
    res: ((U64, U64) | _DriverBusy | String))
    : ((U64, U64) | String) ?
  =>
    match \exhaustive\ res
    | (let a: U64, let b: U64) => (a, b)
    | let err: String => err
    | _DriverBusy => error
    end

  fun _open_c(
    dir: files.FilePath,
    spec: _CoordinatedSpec,
    every: U64)
    : _ConnectorSession iso^ ?
  =>
    match \exhaustive\ _OpenConnectorSession(dir, spec, every, 1, 1)
    | let s: _ConnectorSession iso => consume s
    | let _: String => error
    end

  fun _open_c_hooks(
    dir: files.FilePath,
    spec: _CoordinatedSpec,
    every: U64,
    fail_on: String)
    : _ConnectorSession iso^ ?
  =>
    let hooks: _CoordStoreHooks iso = recover _ScriptedCoordHooks(fail_on) end
    match \exhaustive\
      _OpenConnectorSession(dir, spec, every, 1, 1, consume hooks)
    | let s: _ConnectorSession iso => consume s
    | let _: String => error
    end

  fun _open_l(dir: files.FilePath, spec: _CoordinatedSpec)
    : _ListenerSession iso^ ?
  =>
    match \exhaustive\ _OpenListenerSession(dir, spec, 1, 1)
    | let s: _ListenerSession iso => consume s
    | let _: String => error
    end

  fun _open_l_hooks(
    dir: files.FilePath,
    spec: _CoordinatedSpec,
    fail_on: String)
    : _ListenerSession iso^ ?
  =>
    let hooks: _CoordStoreHooks iso = recover _ScriptedCoordHooks(fail_on) end
    match \exhaustive\ _OpenListenerSession(dir, spec, 1, 1, consume hooks)
    | let s: _ListenerSession iso => consume s
    | let _: String => error
    end

class \nodoc\ _NthEpochFailHook is _CoordStoreHooks
  let _fail_at: USize
  var _count: USize = 0

  new create(fail_at: USize) => _fail_at = fail_at

  fun ref before_ack() => None
  fun ref before_sink() => None
  fun ref after_write(): (String | None) => None
  fun ref after_sync(): (String | None) => None
  fun ref after_rename(): (String | None) => None
  fun ref after_publish(): (String | None) => None

  fun ref after_epoch_write(): (String | None) =>
    _count = _count + 1
    if _count == _fail_at then "nth epoch hook failure" end

  fun ref before_rollforward_rename(): (String | None) => None
  fun ref after_rollforward_rename(): (String | None) => None
  fun ref after_commit_rename(): (String | None) => None
  fun ref after_discard_prepared(): (String | None) => None

primitive \nodoc\ _CoordPhaseCheck
  fun preparing(phase: _ReplayPhase, ending: Bool): Bool =>
    match phase
    | let p: _ReplayPreparingDownstream => p.ending == ending
    else false
    end

  fun committing(phase: _ReplayPhase, ending: Bool): Bool =>
    match phase
    | let c: _ReplayCommittingDownstream => c.ending == ending
    else false
    end
