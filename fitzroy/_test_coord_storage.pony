use buffered = "buffered"
use files = "files"
use pt = "pony_test"

class \nodoc\ _CoordCount
  var count: U64 = 0

  new create(n: U64 = 0) => count = n

primitive \nodoc\ _CoordKey is KeyExtractor[String]
  fun apply(input: String): String => input

primitive \nodoc\ _CoordStateCodec1 is StateCodec[_CoordCount]
  fun schema(): String => "coord/count/1"

  fun encode(state: _CoordCount box, writer: buffered.Writer)
    : Array[ByteSeq] val
  =>
    writer .> u64_be(state.count).done()

  fun decode(data: Array[U8] val): _CoordCount ? =>
    if data.size() != 8 then error end
    let raw = data.read_u64(0)?
    let n = ifdef littleendian then raw.bswap() else raw end
    _CoordCount(n)

primitive \nodoc\ _CoordStateCodecAlt is StateCodec[_CoordCount]
  fun schema(): String => "coord/count/alt"

  fun encode(state: _CoordCount box, writer: buffered.Writer)
    : Array[ByteSeq] val
  =>
    _CoordStateCodec1.encode(state, writer)

  fun decode(data: Array[U8] val): _CoordCount ? =>
    _CoordStateCodec1.decode(data)?

primitive \nodoc\ _CoordStateCodec2 is StateCodec[_CoordCount]
  fun schema(): String => "coord/count/2"

  fun encode(state: _CoordCount box, writer: buffered.Writer)
    : Array[ByteSeq] val
  =>
    _CoordStateCodec1.encode(state, writer)

  fun decode(data: Array[U8] val): _CoordCount ? =>
    _CoordStateCodec1.decode(data)?

primitive \nodoc\ _CoordAdd1 is StateComputation[String, String, _CoordCount]
  fun name(): String => "CoordAdd1"
  fun initial_state(): _CoordCount => _CoordCount

  fun apply(input: String, state: _CoordCount): String =>
    state.count = state.count + 1
    input + ":" + state.count.string()

primitive \nodoc\ _CoordAdd2 is StateComputation[String, String, _CoordCount]
  fun name(): String => "CoordAdd2"
  fun initial_state(): _CoordCount => _CoordCount

  fun apply(input: String, state: _CoordCount): String =>
    state.count = state.count + 10
    input + "=" + state.count.string()

primitive \nodoc\ _CoordSplit is StatelessComputation[String, String]
  fun name(): String => "CoordSplit"

  fun apply(input: String): Iterator[String] =>
    if input.size() == 0 then
      (recover val Array[String] end).values()
    elseif input.contains(",") then
      let parts: Array[String] val = input.split(",")
      parts.values()
    else
      [input].values()
    end

primitive \nodoc\ _CoordFilterPrefix is StatelessComputation[String, String]
  fun name(): String => "CoordFilterPrefix"

  fun apply(input: String): Iterator[String] =>
    if input.size() == 0 then
      (recover val Array[String] end).values()
    else
      [input].values()
    end

class \nodoc\ val _CoordTag
  let text: String

  new val create(text': String) => text = text'

primitive \nodoc\ _CoordTagDecoder is SourceHandler[_CoordTag]
  fun decode(data: Array[U8] val): _CoordTag =>
    _CoordTag(String.from_array(data))

primitive \nodoc\ _CoordTagEncoder is TCPSinkEncoder[_CoordTag]
  fun apply(input: _CoordTag, writer: buffered.Writer): Array[ByteSeq] val =>
    [as ByteSeq: input.text]

primitive \nodoc\ _CoordTagCodecA is Codec[_CoordTag]
  fun schema(): String => "coord/tag/a"

  fun encode(value: _CoordTag, writer: buffered.Writer): Array[ByteSeq] val =>
    [as ByteSeq: value.text]

  fun decode(data: Array[U8] val): _CoordTag =>
    _CoordTag(String.from_array(data))

primitive \nodoc\ _CoordTagCodecB is Codec[_CoordTag]
  fun schema(): String => "coord/tag/b"

  fun encode(value: _CoordTag, writer: buffered.Writer): Array[ByteSeq] val =>
    [as ByteSeq: value.text]

  fun decode(data: Array[U8] val): _CoordTag =>
    _CoordTag(String.from_array(data))

class \nodoc\ _MemImageBuf is (_ImageOutput & _ImageInput)
  embed _data: Array[U8] = Array[U8]
  var _pos: USize = 0
  var _errno: files.FileErrNo = files.FileOK
  var fail_after: (USize | None) = None
  var _writes: USize = 0

  new create(fail_after': (USize | None) = None) =>
    fail_after = fail_after'

  fun ref writev(data: Array[ByteSeq] val): Bool =>
    match fail_after
    | let limit: USize if _writes >= limit => return false
    end
    _writes = _writes + 1
    for chunk in data.values() do
      _data.append(chunk)
    end
    true

  fun bytes(): _Bytes =>
    _data.clone()

  fun ref append_raw(extra: ByteSeq) =>
    _data.append(extra)

  fun ref flip_byte(index: USize) ? =>
    _data(index)? = _data(index)? xor 0x01

  fun ref reset_read() =>
    _pos = 0
    _errno = files.FileOK

  fun ref read(len: USize): Array[U8] iso^ =>
    if _pos >= _data.size() then
      _errno = files.FileEOF
      return recover iso Array[U8] end
    end
    let take = len.min(_data.size() - _pos)
    let cloned: Array[U8] val = _data.clone()
    let start = _pos
    let out = recover iso Array[U8](take) end
    out.copy_from(cloned, start, 0, take)
    _pos = _pos + take
    _errno = files.FileOK
    consume out

  fun errno(): files.FileErrNo => _errno

primitive \nodoc\ _CoordApp
  fun two_keyed(
    stream_id: String = "s1",
    sink_port: U16 = 9001,
    max1: USize = 10,
    max2: USize = 20,
    alt_codec: Bool = false)
    : Application[Replayable]
  =>
    let src = ReplaySourceConfig[String](_Word, "127.0.0.1", 0, stream_id)
    let sink = TCPSinkConfig[String](_Text, "127.0.0.1", sink_port)
    let c1: StateCodec[_CoordCount] =
      if alt_codec then _CoordStateCodecAlt else _CoordStateCodec1 end
    Fitzroy.replay_source[String]("Input", src)
      .key_by(_CoordKey)
      .to(_CoordAdd1 where max_keys = max1, state_codec = c1)
      .to(_CoordSplit where max_outputs = 4)
      .key_by(_CoordKey)
      .to(_CoordAdd2 where max_keys = max2, state_codec = _CoordStateCodec2)
      .to_sink(sink)

  fun filtered_keyed(stream_id: String = "s1"): Application[Replayable] =>
    let src = ReplaySourceConfig[String](_Word, "127.0.0.1", 0, stream_id)
    let sink = TCPSinkConfig[String](_Text, "127.0.0.1", 9001)
    Fitzroy.replay_source[String]("Input", src)
      .to(_CoordFilterPrefix where max_outputs = 1)
      .key_by(_CoordKey)
      .to(_CoordAdd2 where max_keys = 10, state_codec = _CoordStateCodec2)
      .to_sink(sink)

  fun tagged_app(alt_transfer_codec: Bool): Application[Replayable] =>
    let src =
      ReplaySourceConfig[_CoordTag](_CoordTagDecoder, "127.0.0.1", 0, "s1")
    let sink = TCPSinkConfig[_CoordTag](_CoordTagEncoder, "127.0.0.1", 9001)
    let codec: Codec[_CoordTag] =
      if alt_transfer_codec then _CoordTagCodecB else _CoordTagCodecA end
    Fitzroy.replay_source[_CoordTag]("Input", src)
      .to_sink(sink)
      .with_codec[_CoordTag](codec)

  fun plain_app(): Application[Plain] =>
    let src = TCPSourceConfig[String].u32_be(_Word, "127.0.0.1", 0)
    let sink = TCPSinkConfig[String](_Text, "127.0.0.1", 9001)
    Fitzroy.source[String]("Input", src)
      .key_by(_CoordKey)
      .to(_CoordAdd1 where max_keys = 10, state_codec = _CoordStateCodec1)
      .to_sink(sink)

  fun bind_fresh(spec: _CoordinatedSpec, epoch: U64): _Driver iso^ ? =>
    match \exhaustive\ spec.bind_fresh(epoch)
    | let d: _Driver iso => consume d
    | let _: String => error
    end

  fun assert_err[T](
    h: pt.TestHelper,
    value: (T | String),
    expected: String)
  =>
    match value
    | let err: String =>
      if not err.contains(expected) then
        h.fail("expected error containing '" + expected + "', got: " + err)
      end
    else
      h.fail("expected error containing '" + expected + "', got non-error")
    end

  fun assert_reject(
    h: (pt.TestHelper | pt.PropertyHelper),
    value: (_RecoveryPlan | _RecoveryAction | _PlanReject),
    expected: String)
  =>
    match value
    | let rej: _PlanReject =>
      if not rej.reason.contains(expected) then
        h.fail(
          "expected reject containing '" + expected + "', got: " + rej.reason)
      end
    else
      h.fail("expected _PlanReject containing '" + expected + "'")
    end

  fun flatten(chunks: Array[ByteSeq] val): _Bytes =>
    var total: USize = 0
    for c in chunks.values() do total = total + c.size() end
    let out = recover iso Array[U8](total) end
    for c in chunks.values() do out.append(c) end
    consume out

  fun strip_prefix(chunks: Array[ByteSeq] val): _Bytes ? =>
    let raw = flatten(chunks)
    if raw.size() < 4 then error end
    raw.trim(4)

  fun drive_transfers(driver: _Driver, payload: String): Array[_Bytes] ? =>
    let out = Array[_Bytes]
    match \exhaustive\ driver.start(payload.array())
    | let _: _Batch => error
    | let chunks: Array[ByteSeq] val =>
      out.push(strip_prefix(chunks)?)
      if not driver.written() then error end
    | None => None
    | let _: String => error
    end
    while driver.pending() do
      match \exhaustive\ driver.resume()
      | let _: _Batch => error
      | let chunks: Array[ByteSeq] val =>
        out.push(strip_prefix(chunks)?)
        if not driver.written() then error end
      | None => None
      | let _: String => error
      end
    end
    out

  fun drive_transfer(driver: _Driver, payload: String): Array[ByteSeq] val ? =>
    match driver.start(payload.array())
    | let out: Array[ByteSeq] val =>
      if not driver.written() then error end
      while driver.pending() do
        match driver.resume()
        | None => None
        else error
        end
      end
      out
    else error
    end

  fun drive_sink(driver: _Driver, wire_body: _Bytes): String ? =>
    let out = recover iso String end
    match \exhaustive\ driver.start(wire_body)
    | let _: _Batch => error
    | let chunks: Array[ByteSeq] val =>
      out.append(String.from_array(flatten(chunks)))
      if not driver.written() then error end
    | None => None
    | let _: String => error
    end
    while driver.pending() do
      match \exhaustive\ driver.resume()
      | let _: _Batch => error
      | let chunks: Array[ByteSeq] val =>
        out.append(String.from_array(flatten(chunks)))
        if not driver.written() then error end
      | None => None
      | let _: String => error
      end
    end
    consume out

  fun finish_snap(h: pt.TestHelper, snap: _CoordSnapshot): USize ? =>
    var steps: USize = 0
    while true do
      steps = steps + 1
      match \exhaustive\ snap.step()
      | _StepProgress => None
      | _StepDone => return steps
      | let err: String =>
        h.fail("coord snap failed: " + err)
        error
      end
    end
    steps

  fun finish_restore(h: pt.TestHelper, rest: _CoordRestore)
    : (_Driver iso^, USize) ?
  =>
    var steps: USize = 0
    while true do
      steps = steps + 1
      match \exhaustive\ rest.step()
      | _StepProgress => None
      | let driver: _Driver iso => return (consume driver, steps)
      | let err: String =>
        h.fail("coord restore failed: " + err)
        error
      end
    end
    error

  fun write_raw(path: files.FilePath, data: ByteSeq) ? =>
    let out = _OpenTestOut(path)?
    if not out.writev([as ByteSeq: data]) then error end
    match out.sync_and_close()
    | let _: String => error
    end

  fun corrupt_file_tail(path: files.FilePath) ? =>
    let file = files.File.open(path)
    let raw: Array[U8] iso =
      try
        let n = file.size()
        if (file.errno() isnt files.FileOK) or (n == 0) then error end
        let data = file.read(n)
        if (file.errno() isnt files.FileOK) or (data.size() != n) then
          error
        end
        consume data
      else
        file.dispose()
        error
      end
    file.dispose()
    let idx = raw.size() - 1
    raw(idx)? = raw(idx)? xor 0xFF
    let bytes: _Bytes = consume raw
    write_raw(path, bytes)?

class \nodoc\ val _FixedClusterGen is _ClusterIdGen
  let _bytes: _Bytes
  let _fail: Bool

  new val create(bytes: _Bytes, fail': Bool = false) =>
    _bytes = bytes
    _fail = fail'

  fun apply(): _Bytes ? =>
    if _fail then error end
    _bytes

class \nodoc\ _ScriptedCoordHooks is _CoordStoreHooks
  var fail_on: String
  var reenter_abort_snap: (_CoordSnapshot | None) = None
  var reenter_abort_rest: (_CoordRestore | None) = None
  var reenter_step_snap: (_CoordSnapshot | None) = None
  var reenter_step_rest: (_CoordRestore | None) = None
  var reenter_dispose: (_CoordinatedStore | None) = None
  var close_driver: (_Driver | None) = None
  var reenter_err: (String | None) = None
  var reenter_on: String = ""
  embed calls: Array[String] = Array[String]

  new create(fail_on': String = "", reenter_on': String = "") =>
    fail_on = fail_on'
    reenter_on = reenter_on'

  fun ref reset(fail_on': String = "", reenter_on': String = "") =>
    fail_on = fail_on'
    reenter_on = reenter_on'
    reenter_abort_snap = None
    reenter_abort_rest = None
    reenter_step_snap = None
    reenter_step_rest = None
    reenter_dispose = None
    close_driver = None
    reenter_err = None
    calls.clear()

  fun ref _fire(name: String): (String | None) =>
    calls.push(name)
    if reenter_on == name then
      match close_driver
      | let d: _Driver => d.close()
      end
      match reenter_step_snap
      | let s: _CoordSnapshot =>
        match s.step()
        | let err: String => reenter_err = err
        end
      end
      match reenter_step_rest
      | let r: _CoordRestore =>
        match r.step()
        | let err: String => reenter_err = err
        end
      end
      match reenter_abort_snap
      | let s: _CoordSnapshot => s.abort()
      end
      match reenter_abort_rest
      | let r: _CoordRestore => r.abort()
      end
      match reenter_dispose
      | let st: _CoordinatedStore => st.dispose()
      end
    end
    if fail_on == name then "injected / " + name else None end

  fun ref before_ack() => None
  fun ref before_sink() => None
  fun ref after_write(): (String | None) => _fire("after_write")
  fun ref after_sync(): (String | None) => _fire("after_sync")
  fun ref after_rename(): (String | None) => _fire("after_rename")
  fun ref after_publish(): (String | None) => _fire("after_publish")
  fun ref after_epoch_write(): (String | None) => _fire("after_epoch_write")

  fun ref before_rollforward_rename(): (String | None) =>
    _fire("before_rollforward_rename")

  fun ref after_rollforward_rename(): (String | None) =>
    _fire("after_rollforward_rename")

  fun ref after_commit_rename(): (String | None) =>
    _fire("after_commit_rename")

  fun ref after_discard_prepared(): (String | None) =>
    _fire("after_discard_prepared")

class \nodoc\ iso _TestImageV2 is pt.UnitTest
  fun name(): String => "coord/image-v2"

  fun apply(h: pt.TestHelper) ? =>
    let pd: _Bytes = recover val Array[U8].init(0x5A, 32) end
    let zd = _DigestBytes.zero()
    let short_d: _Bytes = recover val Array[U8].init(0x01, 31) end

    let cmeta =
      _ImageMeta(
        0x0102_0304_0506_0708,
        0x1112_1314_1516_1718,
        0x2122_2324_2526_2728,
        pd)
    let cbuf = _MemImageBuf
    let cw =
      _Image.writer_v2(cbuf, "desc-c", [4], cmeta, _CoordConnectorRole)
        as _ImageWriter
    h.assert_true(cw.digest() is None)
    h.assert_true(cw.section(1) is None)
    (let wrote, let werr) = cw.entry("k1", [as ByteSeq: "v1"])
    h.assert_true(werr is None)
    h.assert_eq[USize](12, wrote)
    h.assert_true(cw.digest() is None)
    h.assert_true(cw.finish() is None)
    let cdig = cw.digest() as _Bytes
    h.assert_eq[USize](32, cdig.size())

    cbuf.reset_read()
    let probed =
      _Image.probe_v2(cbuf, "desc-c", _CoordConnectorRole) as _ImageMeta
    h.assert_true(probed.matches(cmeta))

    cbuf.reset_read()
    let cr =
      _Image.reader_v2(cbuf, "desc-c", [4], _CoordConnectorRole) as _ImageReader
    h.assert_true(cr.digest() is None)
    h.assert_eq[U64](0x1112_1314_1516_1718, cr.position())
    h.assert_true((cr.meta() as _ImageMeta).matches(cmeta))
    h.assert_eq[U64](1, cr.section() as U64)
    (let k, let v, let eerr) = cr.entry()
    h.assert_true(eerr is None)
    h.assert_eq[String]("k1", k)
    h.assert_eq[String]("v1", String.from_array(v))
    h.assert_true(cr.digest() is None)
    h.assert_true(cr.finish() is None)
    h.assert_true(_DigestBytes.equal(cdig, cr.digest() as _Bytes))

    let lmeta =
      _ImageMeta(
        0x3132_3334_3536_3738,
        0x4142_4344_4546_4748,
        0x5152_5354_5556_5758,
        zd)
    let lbuf = _MemImageBuf
    let lw =
      _Image.writer_v2(lbuf, "d", [], lmeta, _CoordListenerRole) as _ImageWriter
    h.assert_true(lw.finish() is None)
    let ldig = lw.digest() as _Bytes
    lbuf.reset_read()
    h.assert_true(
      (_Image.probe_v2(lbuf, "d", _CoordListenerRole) as _ImageMeta)
        .matches(lmeta))
    lbuf.reset_read()
    let lr = _Image.reader_v2(lbuf, "d", [], _CoordListenerRole) as _ImageReader
    h.assert_true((lr.meta() as _ImageMeta).matches(lmeta))
    h.assert_true(lr.finish() is None)
    h.assert_true(_DigestBytes.equal(ldig, lr.digest() as _Bytes))

    cbuf.reset_read()
    h.assert_true(
      _Image.probe_v2(cbuf, "desc-c", _CoordListenerRole) is _ImageInvalid)
    cbuf.reset_read()
    h.assert_true(
      _Image.probe_v2(cbuf, "other", _CoordConnectorRole) is _ImageMismatch)
    cbuf.reset_read()
    h.assert_true(_Image.reader(cbuf, "desc-c", [4]) is _ImageInvalid)

    let v1buf = _MemImageBuf
    let v1w = _Image.writer(v1buf, "desc-c", [4], 5) as _ImageWriter
    h.assert_true(v1w.section(0) is None)
    h.assert_true(v1w.finish() is None)
    v1buf.reset_read()
    let v1_in_v2 = _Image.reader_v2(v1buf, "desc-c", [4], _CoordConnectorRole)
    h.assert_true(v1_in_v2 is _ImageInvalid)
    v1buf.reset_read()
    h.assert_true(
      _Image.probe_v2(v1buf, "desc-c", _CoordConnectorRole) is _ImageInvalid)

    let bad_metas: Array[(_ImageMeta, _CoordRole)] =
      [ (_ImageMeta(0, 1, 1, pd), _CoordConnectorRole)
        (_ImageMeta(1, 0, 1, pd), _CoordConnectorRole)
        (_ImageMeta(1, 1, 0, pd), _CoordConnectorRole)
        (_ImageMeta(1, 1, 1, short_d), _CoordConnectorRole)
        (_ImageMeta(1, 1, 1, pd), _CoordListenerRole) ]
    for (bm, br) in bad_metas.values() do
      let b = _MemImageBuf
      h.assert_true(_Image.writer_v2(b, "d", [], bm, br) is _ImageInvalid)
    end

    let fail_buf = _MemImageBuf(1)
    let fw =
      _Image.writer_v2(
        fail_buf, "d", [], _ImageMeta(1, 1, 1, zd), _CoordListenerRole)
        as _ImageWriter
    h.assert_true(fw.finish() is _ImageIOError)
    h.assert_true(fw.digest() is None)

    let extra_buf = _MemImageBuf
    extra_buf.append_raw(cbuf.bytes())
    extra_buf.append_raw("X")
    let er =
      _Image.reader_v2(extra_buf, "desc-c", [4], _CoordConnectorRole)
        as _ImageReader
    h.assert_eq[U64](1, er.section() as U64)
    er.entry()
    h.assert_true(er.finish() is _ImageInvalid)
    h.assert_true(er.digest() is None)

    let flip_buf = _MemImageBuf
    flip_buf.append_raw(cbuf.bytes())
    flip_buf.flip_byte(flip_buf.bytes().size() - 1)?
    let fr =
      _Image.reader_v2(flip_buf, "desc-c", [4], _CoordConnectorRole)
        as _ImageReader
    h.assert_eq[U64](1, fr.section() as U64)
    fr.entry()
    h.assert_true(fr.finish() is _ImageInvalid)
    h.assert_true(fr.digest() is None)

    // Header layout for description "d": magic(5) + len(4) + "d"(1) = 10,
    // followed by pos(8), cp_id(8), commit_epoch(8), role(1), peer_digest(32).
    let base_off: USize = 10
    let raw_l = lbuf.bytes()
    for field_off in [as USize: 0; 8; 16].values() do
      let mutated = recover iso Array[U8](raw_l.size()) end
      mutated.copy_from(raw_l, 0, 0, raw_l.size())
      var j: USize = 0
      while j < 8 do
        mutated(base_off + field_off + j)? = 0
        j = j + 1
      end
      let bytes: _Bytes = consume mutated
      let pb = _MemImageBuf .> append_raw(bytes)
      h.assert_true(
        _Image.probe_v2(pb, "d", _CoordListenerRole) is _ImageInvalid)
      let rb = _MemImageBuf .> append_raw(bytes)
      h.assert_true(
        _Image.reader_v2(rb, "d", [], _CoordListenerRole) is _ImageInvalid)
    end
    let nz_digest = recover iso Array[U8](raw_l.size()) end
    nz_digest.copy_from(raw_l, 0, 0, raw_l.size())
    nz_digest(base_off + 25)? = 0x42
    let nz_bytes: _Bytes = consume nz_digest
    let nz_p =
      _Image.probe_v2(
        _MemImageBuf .> append_raw(nz_bytes), "d", _CoordListenerRole)
    h.assert_true(nz_p is _ImageInvalid)
    let nz_r =
      _Image.reader_v2(
        _MemImageBuf .> append_raw(nz_bytes), "d", [], _CoordListenerRole)
    h.assert_true(nz_r is _ImageInvalid)
    for bad_role in [as U8: 0; 3].values() do
      let mut_arr = recover iso Array[U8](raw_l.size()) end
      mut_arr.copy_from(raw_l, 0, 0, raw_l.size())
      mut_arr(base_off + 24)? = bad_role
      let bytes: _Bytes = consume mut_arr
      let bp =
        _Image.probe_v2(
          _MemImageBuf .> append_raw(bytes), "d", _CoordListenerRole)
      h.assert_true(bp is _ImageInvalid)
      let br =
        _Image.reader_v2(
          _MemImageBuf .> append_raw(bytes), "d", [], _CoordListenerRole)
      h.assert_true(br is _ImageInvalid)
    end

class \nodoc\ iso _TestCoordSpec is pt.UnitTest
  fun name(): String => "coord/spec"

  fun apply(h: pt.TestHelper) ? =>
    let app = _CoordApp.two_keyed()
    let routes = app._prepare() as _Routes
    // Edges for Source -> Keyed1(1) -> Split(2) -> Keyed2(3) -> Sink:
    // 0:_Body, 1:_Decoded, 2:_Selected(1), 3:_Computed(1),
    // 4:_Computed(2), 5:_Selected(3), 6:_Computed(3), 7:_Encoded(0).
    h.assert_eq[USize](8, routes.edges.size())

    let exp_c: Array[Array[USize] val] val =
      [ []; []; []; [10]; [10]; [10]; [10; 20]; [10; 20] ]
    let exp_l: Array[Array[USize] val] val =
      [ [10; 20]; [10; 20]; [10; 20]; [20]; [20]; [20]; []; [] ]
    var cut: USize = 0
    while cut < routes.edges.size() do
      let cspec =
        app._coordinated_spec("App", "rev/1", _CoordConnectorRole, cut)
          as _CoordinatedSpec
      let lspec =
        app._coordinated_spec("App", "rev/1", _CoordListenerRole, cut)
          as _CoordinatedSpec
      let connector = _Partitions.pair(routes.edges, true, cut)
      let listener = _Partitions.pair(routes.edges, false, cut)
      let left: Array[USize] val =
        if cut < 3 then [] elseif cut < 6 then [1] else [1; 3] end
      let right: Array[USize] val =
        if cut < 3 then [1; 3] elseif cut < 6 then [3] else [] end
      h.assert_array_eq[USize](left, connector.state)
      h.assert_array_eq[USize](right, listener.state)
      h.assert_array_eq[USize](
        if cut < 4 then [] else [2] end, connector.stateless)
      h.assert_array_eq[USize](
        if cut < 4 then [2] else [] end, listener.stateless)
      h.assert_array_eq[USize](exp_c(cut)?, cspec.limits)
      h.assert_array_eq[USize](exp_l(cut)?, lspec.limits)
      h.assert_true(cspec.description != lspec.description)
      h.assert_false(_DigestBytes.equal(cspec.spec_digest, lspec.spec_digest))

      _CoordApp.assert_err[_Driver iso](
        h, cspec.bind_fresh(0), "checkpoint / invalid epoch")
      let cd: _Driver = _CoordApp.bind_fresh(cspec, 1)?
      let ld: _Driver = _CoordApp.bind_fresh(lspec, 1)?
      if cspec.limits.size() > 0 then
        _CoordApp.assert_err[None](
          h,
          cd._load_slot(0, "k", [0; 0; 0; 0; 0; 0; 0; 1]),
          "driver sealed")
      end
      if lspec.limits.size() > 0 then
        _CoordApp.assert_err[None](
          h,
          ld._load_slot(0, "k", [0; 0; 0; 0; 0; 0; 0; 1]),
          "driver sealed")
      end
      cut = cut + 1
    end

    (let bjob, let bspec) =
      app._coordinated_bundle("App", "rev/1", _CoordListenerRole, 10)
        as (_CoordinatedJob, _CoordinatedSpec)
    h.assert_eq[USize](routes.preferred(), bjob.cut_index)
    h.assert_eq[USize](routes.preferred(), bspec.cut_index)
    let def_spec =
      app._coordinated_spec("App", "rev/1", _CoordListenerRole)
        as _CoordinatedSpec
    h.assert_eq[String](def_spec.description, bspec.description)

    let app_port = _CoordApp.two_keyed(where sink_port = 9999)
    let j1 = app._coordinated_job("App", "rev/1", 10, 3) as _CoordinatedJob
    let j2 = app._coordinated_job("App", "rev/1", 25, 3) as _CoordinatedJob
    let j3 = app_port._coordinated_job("App", "rev/1", 10, 3) as _CoordinatedJob
    h.assert_true(j1.wire_description != j2.wire_description)
    h.assert_true(j1.wire_description != j3.wire_description)

    let s1 =
      app._coordinated_spec("App", "rev/1", _CoordListenerRole, 3)
        as _CoordinatedSpec
    let s_port =
      app_port._coordinated_spec("App", "rev/1", _CoordListenerRole, 3)
        as _CoordinatedSpec
    h.assert_eq[String](s1.description, s_port.description)
    h.assert_true(_DigestBytes.equal(s1.spec_digest, s_port.spec_digest))

    // Transfer Codec.schema() changes wire_description only, not durable spec.
    (let tj_a, let ts_a) =
      _CoordApp.tagged_app(false)
        ._coordinated_bundle("App", "rev/1", _CoordListenerRole, 10)
        as (_CoordinatedJob, _CoordinatedSpec)
    (let tj_b, let ts_b) =
      _CoordApp.tagged_app(true)
        ._coordinated_bundle("App", "rev/1", _CoordListenerRole, 10)
        as (_CoordinatedJob, _CoordinatedSpec)
    h.assert_true(tj_a.wire_description != tj_b.wire_description)
    h.assert_eq[String](ts_a.description, ts_b.description)
    h.assert_true(_DigestBytes.equal(ts_a.spec_digest, ts_b.spec_digest))

    (let j_rev, let s_rev) =
      app._coordinated_bundle("App", "rev/2", _CoordListenerRole, 10, 3)
        as (_CoordinatedJob, _CoordinatedSpec)
    (let j_stream, let s_stream) =
      _CoordApp.two_keyed(where stream_id = "s2")
        ._coordinated_bundle("App", "rev/1", _CoordListenerRole, 10, 3)
        as (_CoordinatedJob, _CoordinatedSpec)
    (let j_codec, let s_codec) =
      _CoordApp.two_keyed(where alt_codec = true)
        ._coordinated_bundle("App", "rev/1", _CoordListenerRole, 10, 3)
        as (_CoordinatedJob, _CoordinatedSpec)
    (let j_cut, let s_cut) =
      app._coordinated_bundle("App", "rev/1", _CoordListenerRole, 10, 4)
        as (_CoordinatedJob, _CoordinatedSpec)
    h.assert_true(s1.description != s_rev.description)
    h.assert_true(s1.description != s_stream.description)
    h.assert_true(s1.description != s_codec.description)
    h.assert_true(s1.description != s_cut.description)
    h.assert_true(j1.wire_description != j_rev.wire_description)
    h.assert_true(j1.wire_description != j_stream.wire_description)
    h.assert_true(j1.wire_description != j_codec.wire_description)
    h.assert_true(j1.wire_description != j_cut.wire_description)

    _CoordApp.assert_err[_CoordinatedJob](
      h, app._coordinated_job("App", "", 10), "empty application revision")
    _CoordApp.assert_err[_CoordinatedJob](
      h, app._coordinated_job("App", "rev/1", 0), "interval must be positive")
    _CoordApp.assert_err[_CoordinatedJob](
      h, app._coordinated_job("App", "rev/1", 10, 99), "invalid cut index")
    _CoordApp.assert_err[_CoordinatedSpec](
      h,
      app._coordinated_spec("App", "", _CoordListenerRole),
      "empty application revision")
    _CoordApp.assert_err[_CoordinatedSpec](
      h,
      app._coordinated_spec("App", "rev/1", _CoordListenerRole, 99),
      "invalid cut index")
    let plain = _CoordApp.plain_app()
    _CoordApp.assert_err[_CoordinatedJob](
      h,
      plain._coordinated_job("App", "rev/1", 10),
      "requires replay source")
    _CoordApp.assert_err[_CoordinatedSpec](
      h,
      plain._coordinated_spec("App", "rev/1", _CoordListenerRole),
      "requires replay source")

    let no_codec =
      Fitzroy.replay_source[String](
        "Input", ReplaySourceConfig[String](_Word, "127.0.0.1", 0, "s1"))
        .key_by(_CoordKey)
        .to(_CoordAdd1 where max_keys = 10)
        .to_sink(TCPSinkConfig[String](_Text, "127.0.0.1", 9001))
    _CoordApp.assert_err[_CoordinatedSpec](
      h,
      no_codec._coordinated_spec("App", "rev/1", _CoordListenerRole),
      "missing state codec")
    let empty_stream = _CoordApp.two_keyed(where stream_id = "")
    _CoordApp.assert_err[_CoordinatedSpec](
      h,
      empty_stream._coordinated_spec("App", "rev/1", _CoordListenerRole),
      "empty stream id")

    _CoordApp.assert_err[(_CoordinatedJob, _CoordinatedSpec)](
      h,
      app._coordinated_bundle("App", "", _CoordListenerRole, 10),
      "empty application revision")
    _CoordApp.assert_err[(_CoordinatedJob, _CoordinatedSpec)](
      h,
      app._coordinated_bundle("App", "rev/1", _CoordListenerRole, 0),
      "interval must be positive")
    _CoordApp.assert_err[(_CoordinatedJob, _CoordinatedSpec)](
      h,
      app._coordinated_bundle("App", "rev/1", _CoordListenerRole, 10, 99),
      "invalid cut index")
    _CoordApp.assert_err[(_CoordinatedJob, _CoordinatedSpec)](
      h,
      plain._coordinated_bundle("App", "rev/1", _CoordListenerRole, 10),
      "requires replay source")
    let bad_sink = _CoordApp.two_keyed(where sink_port = 0)
    _CoordApp.assert_err[(_CoordinatedJob, _CoordinatedSpec)](
      h,
      bad_sink._coordinated_bundle("App", "rev/1", _CoordListenerRole, 10),
      "port")
    let missing_tx =
      Fitzroy.replay_source[_CoordTag](
        "Input",
        ReplaySourceConfig[_CoordTag](_CoordTagDecoder, "127.0.0.1", 0, "s1"))
        .to_sink(TCPSinkConfig[_CoordTag](_CoordTagEncoder, "127.0.0.1", 9001))
    _CoordApp.assert_err[(_CoordinatedJob, _CoordinatedSpec)](
      h,
      missing_tx._coordinated_bundle("App", "rev/1", _CoordListenerRole, 10),
      "codec")
    let huge =
      String.from_array(
        recover val Array[U8].init('a', _Limits.description() + 1) end)
    _CoordApp.assert_err[(_CoordinatedJob, _CoordinatedSpec)](
      h,
      app._coordinated_bundle(huge, "rev/1", _CoordListenerRole, 10),
      "description too large")
    _CoordApp.assert_err[_CoordinatedJob](
      h,
      app._coordinated_job(huge, "rev/1", 10),
      "job description too large")

class \nodoc\ iso _TestCoordTransfer is pt.UnitTest
  fun name(): String => "coord/transfer"

  fun apply(h: pt.TestHelper) ? =>
    h.assert_error({()? => _Transfer.for_epoch(U64(0))? })
    let tx = _Transfer.for_epoch(U64(7))?
    let pkt = tx([as ByteSeq: "hello"], 11, "k1") as Array[ByteSeq] val
    let body = _CoordApp.strip_prefix(pkt)?

    h.assert_error({()? => _Record(body, 1, 0, true)? })
    h.assert_error({()? => _Record(body, 1, 10, true, 10, U64(0))? })
    h.assert_error({()? => _Record(body, 1, 10, true, 10, U64(6))? })
    h.assert_error({()? => _Record(body, 1, 11, true, 11, U64(7))? })
    h.assert_error({()? => _Record(body, 1, 12, true, 10, U64(7))? })
    let rec = _Record(body, 1, 10, true, 10, U64(7))?
    h.assert_eq[U64](11, rec.frame)
    h.assert_eq[String]("k1", rec.key as String)
    h.assert_eq[String]("hello", String.from_array(rec.body))

    let v1_tx = _Transfer
    let v1_pkt = v1_tx([as ByteSeq: "hello"], 11, "k1") as Array[ByteSeq] val
    let v1_body = _CoordApp.strip_prefix(v1_pkt)?
    h.assert_error({()? => _Record(v1_body, 1, 10, true, 10, U64(7))? })
    h.assert_error({()? => _Record(v1_body, 1, 10, true, 10, None)? })

    let big_key =
      String.from_array(recover val Array[U8].init('k', 1_048_576) end)
    let big_val: _Bytes = recover val Array[U8].init('v', 1_048_576) end
    let big_tx = _Transfer.for_epoch(U64.max_value())?
    let big_pkt =
      big_tx([as ByteSeq: big_val], U64.max_value(), big_key)
        as Array[ByteSeq] val
    let big_body = _CoordApp.strip_prefix(big_pkt)?
    h.assert_true(big_body.size() <= _Wire.limit_v2())
    let big_rec = _Record(big_body, 1, 0, true, 0, U64.max_value())?
    h.assert_eq[USize](1_048_576, big_rec.body.size())
    let oversized: _Bytes =
      recover val Array[U8].init(0, _Wire.limit_v2() + 1) end
    h.assert_error({()? => _Record(oversized, 1, 0, true, 0, U64(7))? })

    let app = _CoordApp.two_keyed()
    let cspec =
      app._coordinated_spec("App", "rev/1", _CoordConnectorRole, 3)
        as _CoordinatedSpec
    let lspec =
      app._coordinated_spec("App", "rev/1", _CoordListenerRole, 3)
        as _CoordinatedSpec
    h.assert_true(cspec.one_per_frame)
    let cd: _Driver = cspec._bind_restore(5, 10)?
    let ld: _Driver = lspec._bind_restore(5, 10)?
    h.assert_eq[U64](10, cd.completed())
    h.assert_eq[U64](0, ld.records())
    h.assert_eq[U64](10, ld.original_frame())

    let wire1 = _CoordApp.drive_transfer(cd, "alpha")?
    h.assert_true(ld.start(_CoordApp.strip_prefix(wire1)?) is None)
    h.assert_true(ld.pending())
    h.assert_eq[U64](10, ld.original_frame())
    let out1 = ld.resume() as Array[ByteSeq] val
    h.assert_eq[String](
      "alpha:1=10", String.from_array(_CoordApp.flatten(out1)))
    h.assert_eq[U64](10, ld.original_frame())
    h.assert_true(ld.written())
    h.assert_true(ld.resume() is None)
    h.assert_eq[U64](11, cd.completed())
    h.assert_eq[U64](1, ld.records())
    h.assert_eq[U64](11, ld.original_frame())

    // Discard sequence 1 so bad_pkt2 carries sequence 2.
    let bad_tx = _Transfer.for_epoch(U64(5))?
    bad_tx([as ByteSeq: "alpha:2"], 13)
    let bad_pkt2 = bad_tx([as ByteSeq: "alpha:2"], 13) as Array[ByteSeq] val
    _CoordApp.assert_err[(_SinkBuffers | _Batch | None)](
      h, ld.start(_CoordApp.strip_prefix(bad_pkt2)?), "invalid frame")
    h.assert_eq[U64](11, ld.original_frame())

    let fail_ld: _Driver = lspec._bind_restore(5, 10)?
    let bad_seq_tx = _Transfer.for_epoch(U64(5))?
    bad_seq_tx([as ByteSeq: "x"], 11)
    let bad_seq = bad_seq_tx([as ByteSeq: "x"], 12) as Array[ByteSeq] val
    _CoordApp.assert_err[(_SinkBuffers | _Batch | None)](
      h, fail_ld.start(_CoordApp.strip_prefix(bad_seq)?), "invalid transfer")
    h.assert_eq[U64](10, fail_ld.original_frame())

    let max_ld: _Driver = lspec._bind_restore(5, U64.max_value())?
    let max_tx = _Transfer.for_epoch(U64(5))?
    let max_pkt =
      max_tx([as ByteSeq: "x"], U64.max_value()) as Array[ByteSeq] val
    _CoordApp.assert_err[(_SinkBuffers | _Batch | None)](
      h, max_ld.start(_CoordApp.strip_prefix(max_pkt)?), "invalid transfer")

    let ov_ld: _Driver = lspec._bind_restore(5, U64.max_value() - 1)?
    let ov_tx = _Transfer.for_epoch(U64(5))?
    let ov_p1 =
      ov_tx([as ByteSeq: "a:1"], U64.max_value()) as Array[ByteSeq] val
    h.assert_eq[String](
      "a:1=10", _CoordApp.drive_sink(ov_ld, _CoordApp.strip_prefix(ov_p1)?)?)
    let ov_p2 =
      ov_tx([as ByteSeq: "a:2"], U64.max_value()) as Array[ByteSeq] val
    _CoordApp.assert_err[(_SinkBuffers | _Batch | None)](
      h, ov_ld.start(_CoordApp.strip_prefix(ov_p2)?), "invalid frame")

    let cd_ep5: _Driver = cspec._bind_restore(5, 10)?
    let ld_ep6: _Driver = lspec._bind_restore(6, 10)?
    let ep5_wire = _CoordApp.drive_transfer(cd_ep5, "alpha")?
    _CoordApp.assert_err[(_SinkBuffers | _Batch | None)](
      h, ld_ep6.start(_CoordApp.strip_prefix(ep5_wire)?), "invalid transfer")
    h.assert_eq[U64](10, ld_ep6.original_frame())

    for cut in [as USize: 0; 1; 2; 4; 5; 6; 7].values() do
      let cs =
        app._coordinated_spec("App", "rev/1", _CoordConnectorRole, cut)
          as _CoordinatedSpec
      let ls =
        app._coordinated_spec("App", "rev/1", _CoordListenerRole, cut)
          as _CoordinatedSpec
      let cdrv: _Driver = cs._bind_restore(9, 20)?
      let ldrv: _Driver = ls._bind_restore(9, 20)?
      let wires = _CoordApp.drive_transfers(cdrv, "x")?
      h.assert_eq[USize](1, wires.size())
      let out = _CoordApp.drive_sink(ldrv, wires(0)?)?
      h.assert_eq[String]("x:1=10", out)
      h.assert_eq[U64](21, cdrv.completed())
      h.assert_eq[U64](21, ldrv.original_frame())
    end

    let cs4 =
      app._coordinated_spec("App", "rev/1", _CoordConnectorRole, 4)
        as _CoordinatedSpec
    let ls4 =
      app._coordinated_spec("App", "rev/1", _CoordListenerRole, 4)
        as _CoordinatedSpec
    h.assert_false(cs4.one_per_frame)
    let c4: _Driver = cs4._bind_restore(3, 5)?
    let l4: _Driver = ls4._bind_restore(3, 5)?
    let multi = _CoordApp.drive_transfers(c4, "p,q")?
    h.assert_eq[USize](2, multi.size())
    h.assert_eq[String]("p=10", _CoordApp.drive_sink(l4, multi(0)?)?)
    h.assert_eq[String]("q:1=10", _CoordApp.drive_sink(l4, multi(1)?)?)
    h.assert_eq[U64](6, l4.original_frame())
    let empty_f = _CoordApp.filtered_keyed()
    let cf =
      empty_f._coordinated_spec("App", "rev/1", _CoordConnectorRole, 2)
        as _CoordinatedSpec
    let cf_drv: _Driver = cf._bind_restore(3, 5)?
    h.assert_eq[USize](0, _CoordApp.drive_transfers(cf_drv, "")?.size())

class \nodoc\ iso _TestEpochFile is pt.UnitTest
  fun name(): String => "coord/epoch-file"

  fun apply(h: pt.TestHelper) ? =>
    let cid = _CryptoClusterIdGen()?
    h.assert_true(_ClusterIdBytes.valid(cid))
    let sd = _DigestBytes.sha256("spec-v2")?
    let other_sd = _DigestBytes.sha256("other-spec")?

    let crec =
      _EpochRecord(
        _CoordConnectorRole,
        cid,
        0x0102_0304_0506_0708,
        0x0102_0304_0506_0707,
        sd)
    let cbytes = _EpochFile.encode(crec) as _Bytes
    h.assert_eq[USize](102, cbytes.size())
    let cdec =
      _EpochFile.decode(cbytes, _CoordConnectorRole, sd) as _EpochRecord
    h.assert_eq[U64](0x0102_0304_0506_0708, cdec.epoch)
    h.assert_eq[U64](0x0102_0304_0506_0707, cdec.min_peer_epoch)
    h.assert_true(_DigestBytes.equal(cid, cdec.cluster_id))

    let lrec =
      _EpochRecord(_CoordListenerRole, cid, 0x090A_0B0C_0D0E_0F10, 0, sd)
    let lbytes = _EpochFile.encode(lrec) as _Bytes
    let ldec =
      _EpochFile.decode(lbytes, _CoordListenerRole, sd) as _EpochRecord
    h.assert_eq[U64](0x090A_0B0C_0D0E_0F10, ldec.epoch)
    h.assert_eq[U64](0, ldec.min_peer_epoch)

    _CoordApp.assert_err[_EpochRecord](
      h,
      _EpochFile.decode(cbytes, _CoordListenerRole, sd),
      "incompatible epoch file")
    _CoordApp.assert_err[_EpochRecord](
      h,
      _EpochFile.decode(cbytes, _CoordConnectorRole, other_sd),
      "incompatible epoch file")
    let short_sd: _Bytes = recover val Array[U8].init(0x01, 31) end
    _CoordApp.assert_err[_EpochRecord](
      h,
      _EpochFile.decode(cbytes, _CoordConnectorRole, short_sd),
      "incompatible epoch file")
    _CoordApp.assert_err[_EpochRecord](
      h,
      _EpochFile.decode(cbytes.trim(0, 101), _CoordConnectorRole, sd),
      "invalid epoch file")
    let extra = recover iso Array[U8](103) end
    extra.copy_from(cbytes, 0, 0, 102)
    extra.push(0)
    _CoordApp.assert_err[_EpochRecord](
      h,
      _EpochFile.decode(consume extra, _CoordConnectorRole, sd),
      "invalid epoch file")

    let flipped = recover iso Array[U8](102) end
    flipped.copy_from(cbytes, 0, 0, 102)
    flipped(25)? = flipped(25)? xor 0x01
    _CoordApp.assert_err[_EpochRecord](
      h,
      _EpochFile.decode(consume flipped, _CoordConnectorRole, sd),
      "invalid epoch file")

    let bad_magic = _sign_epoch("FZEP\x02", 1, cid, 3, 2, sd)?
    _CoordApp.assert_err[_EpochRecord](
      h,
      _EpochFile.decode(bad_magic, _CoordConnectorRole, sd),
      "invalid epoch file")
    for bad_role in [as U8: 0; 3].values() do
      let raw_br = _sign_epoch(_EpochFile.magic(), bad_role, cid, 3, 2, sd)?
      _CoordApp.assert_err[_EpochRecord](
        h,
        _EpochFile.decode(raw_br, _CoordConnectorRole, sd),
        "invalid epoch file")
    end

    let zero_cid: _Bytes = recover val Array[U8].init(0, 16) end
    let short_cid: _Bytes = recover val Array[U8].init(0x11, 15) end
    _CoordApp.assert_err[_Bytes](
      h,
      _EpochFile.encode(_EpochRecord(_CoordConnectorRole, short_cid, 1, 0, sd)),
      "invalid epoch record")
    _CoordApp.assert_err[_Bytes](
      h,
      _EpochFile.encode(_EpochRecord(_CoordConnectorRole, cid, 1, 0, short_sd)),
      "invalid epoch record")
    _CoordApp.assert_err[_Bytes](
      h,
      _EpochFile.encode(_EpochRecord(_CoordConnectorRole, zero_cid, 1, 0, sd)),
      "invalid epoch record")
    _CoordApp.assert_err[_Bytes](
      h,
      _EpochFile.encode(_EpochRecord(_CoordConnectorRole, cid, 0, 0, sd)),
      "invalid epoch record")
    _CoordApp.assert_err[_Bytes](
      h,
      _EpochFile.encode(_EpochRecord(_CoordConnectorRole, cid, 2, 3, sd)),
      "invalid epoch record")
    _CoordApp.assert_err[_Bytes](
      h,
      _EpochFile.encode(_EpochRecord(_CoordListenerRole, cid, 2, 1, sd)),
      "invalid epoch record")

    let bad_decoded: Array[(_Bytes, _CoordRole)] =
      [ (_sign_epoch(_EpochFile.magic(), 1, zero_cid, 1, 0, sd)?,
          _CoordConnectorRole)
        (_sign_epoch(_EpochFile.magic(), 1, cid, 0, 0, sd)?,
          _CoordConnectorRole)
        (_sign_epoch(_EpochFile.magic(), 1, cid, 2, 3, sd)?,
          _CoordConnectorRole)
        (_sign_epoch(_EpochFile.magic(), 2, cid, 2, 1, sd)?,
          _CoordListenerRole) ]
    for (raw_bad, exp_role) in bad_decoded.values() do
      _CoordApp.assert_err[_EpochRecord](
        h,
        _EpochFile.decode(raw_bad, exp_role, sd),
        "incompatible epoch file")
    end

    // Encode with spec.spec_digest so 102 bytes opens cleanly and 103 bytes
    // fails specifically on invalid epoch size.
    let spec =
      _CoordApp.two_keyed()
        ._coordinated_spec("App", "rev/1", _CoordConnectorRole, 3)
        as _CoordinatedSpec
    let valid_bytes =
      _EpochFile.encode(
        _EpochRecord(_CoordConnectorRole, cid, 3, 2, spec.spec_digest))
        as _Bytes
    let auth = files.FileAuth(h.env.root)
    let dir = files.FilePath.mkdtemp(auth, "/tmp/fitz-epoch-")?
    h.dispose_when_done(_RemoveDir(dir))
    let fpath = files.FilePath.from(dir, "epoch", dir.caps)?
    _CoordApp.write_raw(fpath, valid_bytes)?
    let ok_store = _CoordinatedStorage.open(dir, spec) as _CoordinatedStore
    ok_store.dispose()

    let out103 = _OpenTestOut(fpath)?
    h.assert_true(out103.writev([as ByteSeq: valid_bytes; "X"]))
    h.assert_true(out103.sync_and_close() is None)
    _CoordApp.assert_err[(_CoordinatedStore | _StoreLocked)](
      h, _CoordinatedStorage.open(dir, spec), "invalid epoch file")

  fun _sign_epoch(
    magic: String,
    role: U8,
    cid: _Bytes,
    epoch: U64,
    min_peer: U64,
    sd: _Bytes)
    : _Bytes ?
  =>
    let w: buffered.Writer = buffered.Writer
    w.write(magic)
    w.u8(role)
    w.write(cid)
    w.u64_be(epoch)
    w.u64_be(min_peer)
    w.write(sd)
    let prefix = _CoordApp.flatten(w.done())
    let sum = _DigestBytes.sha256(String.from_array(prefix))?
    let out = recover iso Array[U8](prefix.size() + sum.size()) end
    out.copy_from(prefix, 0, 0, prefix.size())
    out.copy_from(sum, 0, prefix.size(), sum.size())
    consume out

class \nodoc\ iso _TestCoordStorageRoundtrip is pt.UnitTest
  fun name(): String => "coord/storage-roundtrip"

  fun apply(h: pt.TestHelper) ? =>
    let auth = files.FileAuth(h.env.root)
    _test_strict_rollback_and_restore(h, auth)?
    _test_nonstrict_zero_frame_rollforward(h, auth)?

  fun _test_strict_rollback_and_restore(
    h: pt.TestHelper,
    auth: files.FileAuth)
    ?
  =>
    let dir_c = files.FilePath.mkdtemp(auth, "/tmp/fitz-coord-c-")?
    let dir_l = files.FilePath.mkdtemp(auth, "/tmp/fitz-coord-l-")?
    h.dispose_when_done(_RemoveDir(dir_c))
    h.dispose_when_done(_RemoveDir(dir_l))

    // Cut 3 places Keyed1 on Connector and Keyed2 on Listener.
    let app = _CoordApp.two_keyed()
    let cspec =
      app._coordinated_spec("App", "rev/1", _CoordConnectorRole, 3)
        as _CoordinatedSpec
    let lspec =
      app._coordinated_spec("App", "rev/1", _CoordListenerRole, 3)
        as _CoordinatedSpec
    let cid = _CryptoClusterIdGen()?

    var cp1_c_digest: _Bytes = _DigestBytes.zero()
    var cp1_l_digest: _Bytes = _DigestBytes.zero()
    var cp1_c_meta = _ImageMeta(1, 4, 1, _DigestBytes.zero())
    let cp1_l_meta = _ImageMeta(1, 4, 1, _DigestBytes.zero())

    let cs1 = _CoordinatedStorage.open(dir_c, cspec) as _CoordinatedStore
    let ls1 = _CoordinatedStorage.open(dir_l, lspec) as _CoordinatedStore
    try
      h.assert_true(cs1.write_epoch(cid, 1, 0) is None)
      h.assert_true(ls1.write_epoch(cid, 1, 0) is None)
      h.assert_true(cs1.write_epoch(cid, 1, 1) is None)

      let cd: _Driver = _CoordApp.bind_fresh(cspec, 1)?
      let ld: _Driver = _CoordApp.bind_fresh(lspec, 1)?
      for w in ["a"; "b"; "a"; "c"].values() do
        let wire = _CoordApp.drive_transfer(cd, w)?
        _CoordApp.drive_sink(ld, _CoordApp.strip_prefix(wire)?)?
      end
      h.assert_eq[U64](4, cd.completed())
      h.assert_eq[U64](4, ld.original_frame())

      let lsnap1 = ls1.prepare_listener(ld, 1, 4, 1, 1, 1) as _CoordSnapshot
      h.assert_true(_CoordApp.finish_snap(h, lsnap1)? > 1)
      h.assert_true(ld.paused())
      let lpause1 = lsnap1.pause() as _DriverPause
      cp1_l_digest = lsnap1.digest() as _Bytes
      h.assert_eq[USize](32, cp1_l_digest.size())
      lsnap1.abort()
      h.assert_true(_DigestBytes.equal(cp1_l_digest, lsnap1.digest() as _Bytes))
      h.assert_true(ls1.prepared_meta() isnt None)
      h.assert_true(ls1.current_meta() is None)

      ifdef posix then
        let ep_info =
          files.FileInfo(files.FilePath.from(dir_l, "epoch", dir_l.caps)?)?
        let prep_info =
          files.FileInfo(files.FilePath.from(dir_l, "prepared", dir_l.caps)?)?
        h.assert_eq[U32](0x180, ep_info.mode.u32())
        h.assert_eq[U32](0x180, prep_info.mode.u32())
      end

      let cpause1 = cd.pause() as _DriverPause
      let csnap1 =
        cs1.commit_connector(cd, cpause1, 1, 1, cp1_l_digest, 1, 1)
          as _CoordSnapshot
      h.assert_true(_CoordApp.finish_snap(h, csnap1)? > 1)
      h.assert_true(cd.idle())
      cp1_c_meta = csnap1.meta()
      cp1_c_digest = csnap1.digest() as _Bytes

      h.assert_true(ls1.commit_prepared(ld, lpause1, cp1_l_meta) is None)
      h.assert_true(ld.idle())
      h.assert_true(ls1.prepared_meta() is None)
      h.assert_true((ls1.current_meta() as _ImageMeta).matches(cp1_l_meta))

      // Prepare cp 2 on Listener only (uncommitted before crash).
      for w in ["a"; "d"].values() do
        let wire = _CoordApp.drive_transfer(cd, w)?
        _CoordApp.drive_sink(ld, _CoordApp.strip_prefix(wire)?)?
      end
      let lsnap2 = ls1.prepare_listener(ld, 2, 6, 1, 1, 1) as _CoordSnapshot
      _CoordApp.finish_snap(h, lsnap2)?
    else error
    then
      cs1.dispose()
      ls1.dispose()
    end

    let c_pend = files.FilePath.from(dir_c, "pending", dir_c.caps)?
    let c_ep_pend = files.FilePath.from(dir_c, "epoch.pending", dir_c.caps)?
    _CoordApp.write_raw(c_pend, "tmp1")?
    _CoordApp.write_raw(c_ep_pend, "tmp2")?

    let cs2 = _CoordinatedStorage.open(dir_c, cspec) as _CoordinatedStore
    let ls2 = _CoordinatedStorage.open(dir_l, lspec) as _CoordinatedStore
    try
      h.assert_false(c_pend.exists())
      h.assert_false(c_ep_pend.exists())

      let p2 =
        _RecoveryPlanner.plan(
          cs2.connector_disk_state() as _ConnectorDiskState,
          ls2.listener_disk_state() as _ListenerDiskState)
          as _RecoveryPlan
      h.assert_eq[U64](2, p2.active_epoch)
      let act2 = p2.action as _ActionDiscardPreparedAndRestoreCurrent
      h.assert_eq[U64](1, act2.cp_id)
      h.assert_eq[U64](4, act2.position)
      h.assert_true(
        _DigestBytes.equal(cp1_l_digest, act2.expected_listener_digest))

      h.assert_true(ls2.discard_prepared() is None)
      h.assert_true(ls2.prepared_meta() is None)
      let cr2 = cs2.restore_current(2, cp1_c_meta, None, 1, 1) as _CoordRestore
      (let cd2_iso, let csteps) = _CoordApp.finish_restore(h, cr2)?
      h.assert_true(csteps > 1)
      h.assert_true((cr2.meta() as _ImageMeta).matches(cp1_c_meta))
      h.assert_true(_DigestBytes.equal(cp1_c_digest, cr2.digest() as _Bytes))
      let cd2: _Driver = consume cd2_iso

      let lr2 =
        ls2.restore_current(2, cp1_l_meta, cp1_l_digest, 1, 1) as _CoordRestore
      (let ld2_iso, let lsteps) = _CoordApp.finish_restore(h, lr2)?
      h.assert_true(lsteps > 1)
      h.assert_true((lr2.meta() as _ImageMeta).matches(cp1_l_meta))
      h.assert_true(_DigestBytes.equal(cp1_l_digest, lr2.digest() as _Bytes))
      let ld2: _Driver = consume ld2_iso
      h.assert_eq[U64](4, cd2.completed())
      h.assert_eq[U64](0, ld2.records())
      h.assert_eq[U64](4, ld2.original_frame())
      h.assert_eq[USize](4, ld2._slot_size(0)?)

      // Verify restored Connector count ("a" 2 -> 3) and Listener count
      // ("a:1" 10 -> 20).
      let wire5 = _CoordApp.drive_transfer(cd2, "a")?
      let rec5 =
        _Record(_CoordApp.strip_prefix(wire5)?, 1, 4, false, 4, U64(2))?
      h.assert_eq[String]("a:3", String.from_array(rec5.body))

      let tx2 = _Transfer.for_epoch(U64(2))?
      let probe_pkt = tx2([as ByteSeq: "a:1"], 5) as Array[ByteSeq] val
      let probe_out =
        _CoordApp.drive_sink(ld2, _CoordApp.strip_prefix(probe_pkt)?)?
      h.assert_eq[String]("a:1=20", probe_out)
    else error
    then
      cs2.dispose()
      ls2.dispose()
    end

  fun _test_nonstrict_zero_frame_rollforward(
    h: pt.TestHelper,
    auth: files.FileAuth)
    ?
  =>
    let dir_c = files.FilePath.mkdtemp(auth, "/tmp/fitz-coord-nsc-")?
    let dir_l = files.FilePath.mkdtemp(auth, "/tmp/fitz-coord-nsl-")?
    h.dispose_when_done(_RemoveDir(dir_c))
    h.dispose_when_done(_RemoveDir(dir_l))

    // Cut 2 on filtered_keyed is after _CoordFilterPrefix (non-strict) and
    // before Keyed2 on Listener.
    let app = _CoordApp.filtered_keyed()
    let cspec =
      app._coordinated_spec("App", "rev/1", _CoordConnectorRole, 2)
        as _CoordinatedSpec
    let lspec =
      app._coordinated_spec("App", "rev/1", _CoordListenerRole, 2)
        as _CoordinatedSpec
    h.assert_false(cspec.one_per_frame)
    let cid = _CryptoClusterIdGen()?

    var cp1_l_digest: _Bytes = _DigestBytes.zero()
    var cp2_l_digest: _Bytes = _DigestBytes.zero()
    var cp2_c_digest: _Bytes = _DigestBytes.zero()
    var cp1_c_meta = _ImageMeta(1, 2, 1, _DigestBytes.zero())
    let cp1_l_meta = _ImageMeta(1, 2, 1, _DigestBytes.zero())

    let cs1 = _CoordinatedStorage.open(dir_c, cspec) as _CoordinatedStore
    let ls1 = _CoordinatedStorage.open(dir_l, lspec) as _CoordinatedStore
    try
      h.assert_true(cs1.write_epoch(cid, 1, 0) is None)
      h.assert_true(ls1.write_epoch(cid, 1, 0) is None)
      h.assert_true(cs1.write_epoch(cid, 1, 1) is None)

      let cd: _Driver = _CoordApp.bind_fresh(cspec, 1)?
      let ld: _Driver = _CoordApp.bind_fresh(lspec, 1)?
      for w in ["alpha"; "beta"].values() do
        for wire in _CoordApp.drive_transfers(cd, w)?.values() do
          _CoordApp.drive_sink(ld, wire)?
        end
      end
      let lsnap1 = ls1.prepare_listener(ld, 1, 2, 1, 1, 1) as _CoordSnapshot
      _CoordApp.finish_snap(h, lsnap1)?
      cp1_l_digest = lsnap1.digest() as _Bytes
      let lpause1 = lsnap1.pause() as _DriverPause
      let cpause1 = cd.pause() as _DriverPause
      let csnap1 =
        cs1.commit_connector(cd, cpause1, 1, 1, cp1_l_digest, 1, 1)
          as _CoordSnapshot
      _CoordApp.finish_snap(h, csnap1)?
      cp1_c_meta = csnap1.meta()
      h.assert_true(ls1.commit_prepared(ld, lpause1, cp1_l_meta) is None)
    else error
    then
      cs1.dispose()
      ls1.dispose()
    end

    let cs2 = _CoordinatedStorage.open(dir_c, cspec) as _CoordinatedStore
    let ls2 = _CoordinatedStorage.open(dir_l, lspec) as _CoordinatedStore
    try
      let cr2 = cs2.restore_current(2, cp1_c_meta, None, 1, 1) as _CoordRestore
      (let cd2_iso, _) = _CoordApp.finish_restore(h, cr2)?
      let cd2: _Driver = consume cd2_iso
      let lr2 =
        ls2.restore_current(2, cp1_l_meta, cp1_l_digest, 1, 1) as _CoordRestore
      (let ld2_iso, _) = _CoordApp.finish_restore(h, lr2)?
      let ld2: _Driver = consume ld2_iso
      h.assert_eq[USize](2, ld2._slot_size(0)?)

      h.assert_true(cs2.write_epoch(cid, 2, 1) is None)
      h.assert_true(ls2.write_epoch(cid, 2, 0) is None)
      h.assert_true(cs2.write_epoch(cid, 2, 2) is None)

      let filtered = _CoordApp.drive_transfers(cd2, "")?
      h.assert_eq[USize](0, filtered.size())
      h.assert_eq[U64](3, cd2.completed())
      h.assert_eq[U64](0, ld2.records())
      h.assert_eq[U64](2, ld2.original_frame())

      _CoordApp.assert_err[(_CoordSnapshot | _DriverBusy)](
        h, ls2.prepare_listener(ld2, 2, 1, 2), "invalid checkpoint metadata")

      // Listener prepare with no new frames uses position_override = 3 while
      // pause.position is 0.
      let lsnap2 = ls2.prepare_listener(ld2, 2, 3, 2, 1, 1) as _CoordSnapshot
      _CoordApp.finish_snap(h, lsnap2)?
      cp2_l_digest = lsnap2.digest() as _Bytes
      h.assert_eq[U64](3, lsnap2.meta().position)

      let cpause2 = cd2.pause() as _DriverPause
      let csnap2 =
        cs2.commit_connector(cd2, cpause2, 2, 2, cp2_l_digest, 1, 1)
          as _CoordSnapshot
      _CoordApp.finish_snap(h, csnap2)?
      cp2_c_digest = csnap2.digest() as _Bytes
      // Crash before Listener commit_prepared so Run 3 rolls forward.
    else error
    then
      cs2.dispose()
      ls2.dispose()
    end

    let rf_hooks = _ScriptedCoordHooks
    let cs3 = _CoordinatedStorage.open(dir_c, cspec) as _CoordinatedStore
    let ls3 =
      _CoordinatedStorage.open(dir_l, lspec, rf_hooks) as _CoordinatedStore
    try
      let p3 =
        _RecoveryPlanner.plan(
          cs3.connector_disk_state() as _ConnectorDiskState,
          ls3.listener_disk_state() as _ListenerDiskState)
          as _RecoveryPlan
      h.assert_eq[U64](3, p3.active_epoch)
      let act3 = p3.action as _ActionRollForwardPrepared
      h.assert_eq[U64](2, act3.cp_id)
      h.assert_eq[U64](3, act3.position)
      h.assert_true(
        _DigestBytes.equal(cp2_l_digest, act3.expected_listener_digest))

      let rf_meta = _ImageMeta(2, 3, 2, _DigestBytes.zero())
      let lr3 =
        ls3.roll_forward_prepared(3, rf_meta, cp2_l_digest, 1, 1)
          as _CoordRestore
      (let ld3_iso, _) = _CoordApp.finish_restore(h, lr3)?
      h.assert_array_eq[String](
        ["before_rollforward_rename"; "after_rollforward_rename"],
        rf_hooks.calls)
      h.assert_true((lr3.meta() as _ImageMeta).matches(rf_meta))
      h.assert_true(_DigestBytes.equal(cp2_l_digest, lr3.digest() as _Bytes))
      let ld3: _Driver = consume ld3_iso
      h.assert_true(ls3.prepared_meta() is None)
      h.assert_true((ls3.current_meta() as _ImageMeta).matches(rf_meta))
      h.assert_eq[USize](2, ld3._slot_size(0)?)

      let c2_meta = _ImageMeta(2, 3, 2, cp2_l_digest)
      let cr3 = cs3.restore_current(3, c2_meta, None, 1, 1) as _CoordRestore
      (let cd3_iso, _) = _CoordApp.finish_restore(h, cr3)?
      h.assert_true((cr3.meta() as _ImageMeta).matches(c2_meta))
      h.assert_true(_DigestBytes.equal(cp2_c_digest, cr3.digest() as _Bytes))
      let cd3: _Driver = consume cd3_iso
      let wires4 = _CoordApp.drive_transfers(cd3, "alpha")?
      h.assert_eq[USize](1, wires4.size())
      h.assert_eq[String]("alpha=20", _CoordApp.drive_sink(ld3, wires4(0)?)?)
    else error
    then
      cs3.dispose()
      ls3.dispose()
    end

class \nodoc\ iso _TestCoordStorageFailures is pt.UnitTest
  fun name(): String => "coord/storage-failures"

  fun apply(h: pt.TestHelper) ? =>
    let auth = files.FileAuth(h.env.root)
    let app = _CoordApp.two_keyed()
    let cspec =
      app._coordinated_spec("App", "rev/1", _CoordConnectorRole, 3)
        as _CoordinatedSpec
    let lspec =
      app._coordinated_spec("App", "rev/1", _CoordListenerRole, 3)
        as _CoordinatedSpec
    let other_cspec =
      app._coordinated_spec("App", "rev/2", _CoordConnectorRole, 3)
        as _CoordinatedSpec
    let other_lspec =
      app._coordinated_spec("App", "rev/2", _CoordListenerRole, 3)
        as _CoordinatedSpec
    let cid = _CryptoClusterIdGen()?

    _test_cross_format_and_open(h, auth, app, cspec, lspec, cid)?
    _test_store_guards_and_pause(
      h, auth, cspec, lspec, other_cspec, other_lspec, cid)?
    _test_hooks_and_reentrancy(h, auth, cspec, lspec, cid)?

  fun _test_cross_format_and_open(
    h: pt.TestHelper,
    auth: files.FileAuth,
    app: Application[Replayable],
    cspec: _CoordinatedSpec,
    lspec: _CoordinatedSpec,
    cid: _Bytes)
    ?
  =>
    let single_dir = files.FilePath.mkdtemp(auth, "/tmp/fitz-cf-single-")?
    h.dispose_when_done(_RemoveDir(single_dir))
    let sspec = app._checkpoint_spec("App", "rev/1") as _CheckpointSpec
    let sstore = _Storage.open(single_dir) as _CheckpointStore
    try
      let sdrv: _Driver = sspec.bind()
      _CoordApp.drive_sink(sdrv, "x".array())?
      let cd_x: _Driver = _CoordApp.bind_fresh(cspec, 1)?
      _CoordApp.drive_transfer(cd_x, "x")?
      _CoordApp.assert_err[(_Snapshot | _DriverBusy)](
        h,
        _Checkpoint.snapshot(cd_x, _MemImageBuf),
        "incompatible checkpoint epoch")
      h.assert_true(cd_x.idle())
      _CoordApp.assert_err[(_StoreSnapshot | _DriverBusy)](
        h, sstore.snapshot(cd_x), "incompatible checkpoint epoch")
      h.assert_true(cd_x.idle())
      let prep_v1 = _Checkpoint._prepare_snapshot(sdrv, 64, 262_144)
        as _PreparedSnapshot
      _CoordApp.assert_err[_Snapshot](
        h,
        prep_v1._start_v2(
          _MemImageBuf, 1, 1, _DigestBytes.zero(), _CoordConnectorRole),
        "incompatible checkpoint epoch")
      h.assert_true(sdrv.idle())
      let prep_ep = _Checkpoint._prepare_snapshot(cd_x, 64, 262_144)
        as _PreparedSnapshot
      _CoordApp.assert_err[_Snapshot](
        h,
        prep_ep._start_v2(
          _MemImageBuf, 1, 2, _DigestBytes.zero(), _CoordConnectorRole),
        "incompatible checkpoint epoch")
      h.assert_true(cd_x.idle())
      let ssnap = sstore.snapshot(sdrv) as _StoreSnapshot
      _FinishStoreSnap(h, ssnap)?
    else error
    then
      sstore.dispose()
    end
    let sp = files.FilePath.from(single_dir, "pending", single_dir.caps)?
    let sep = files.FilePath.from(single_dir, "epoch.pending", single_dir.caps)?
    _CoordApp.write_raw(sp, "keep")?
    _CoordApp.write_raw(sep, "keep-ep")?
    _CoordApp.assert_err[(_CoordinatedStore | _StoreLocked)](
      h, _CoordinatedStorage.open(single_dir, cspec), "incompatible checkpoint")
    h.assert_true(sp.exists())
    h.assert_true(sep.exists())

    for artifact in ["epoch"; "prepared"; "epoch.pending"].values() do
      let d = files.FilePath.mkdtemp(auth, "/tmp/fitz-cf-v1-")?
      h.dispose_when_done(_RemoveDir(d))
      let p = files.FilePath.from(d, "pending", d.caps)?
      let a = files.FilePath.from(d, artifact, d.caps)?
      _CoordApp.write_raw(p, "keep")?
      _CoordApp.write_raw(a, "v2-artifact")?
      _CoordApp.assert_err[(_CheckpointStore | _StoreLocked)](
        h, _Storage.open(d), "incompatible checkpoint format")
      h.assert_true(p.exists())
    end

    let bad_v1_cur = files.FilePath.mkdtemp(auth, "/tmp/fitz-cf-v1cur-")?
    h.dispose_when_done(_RemoveDir(bad_v1_cur))
    let v1_keep_p = files.FilePath.from(bad_v1_cur, "pending", bad_v1_cur.caps)?
    _CoordApp.write_raw(v1_keep_p, "keep")?
    let v1_cur_dir =
      files.FilePath.from(bad_v1_cur, "current", bad_v1_cur.caps)?
    h.assert_true(v1_cur_dir.mkdir())
    _CoordApp.assert_err[(_CheckpointStore | _StoreLocked)](
      h, _Storage.open(bad_v1_cur), "invalid checkpoint file")
    h.assert_true(v1_keep_p.exists())

    let prep_no_ep = files.FilePath.mkdtemp(auth, "/tmp/fitz-cf-prepnoep-")?
    h.dispose_when_done(_RemoveDir(prep_no_ep))
    _CoordApp.write_raw(
      files.FilePath.from(prep_no_ep, "prepared", prep_no_ep.caps)?, "data")?
    _CoordApp.assert_err[(_CoordinatedStore | _StoreLocked)](
      h,
      _CoordinatedStorage.open(prep_no_ep, lspec),
      "incompatible checkpoint format")

    let coord_dir = files.FilePath.mkdtemp(auth, "/tmp/fitz-cf-coord-")?
    h.dispose_when_done(_RemoveDir(coord_dir))
    let cstore = _CoordinatedStorage.open(coord_dir, cspec) as _CoordinatedStore
    h.assert_true(cstore.write_epoch(cid, 1, 0) is None)
    cstore.dispose()
    let cp = files.FilePath.from(coord_dir, "pending", coord_dir.caps)?
    let cep = files.FilePath.from(coord_dir, "epoch.pending", coord_dir.caps)?
    _CoordApp.write_raw(cp, "keep2")?
    _CoordApp.write_raw(cep, "keep2-ep")?
    _CoordApp.assert_err[(_CoordinatedStore | _StoreLocked)](
      h, _CoordinatedStorage.open(coord_dir, lspec), "incompatible epoch")
    h.assert_true(cp.exists())
    h.assert_true(cep.exists())

    let cspec_rev2 =
      app._coordinated_spec("App", "rev/2", _CoordConnectorRole, 3)
        as _CoordinatedSpec
    _CoordApp.assert_err[(_CoordinatedStore | _StoreLocked)](
      h, _CoordinatedStorage.open(coord_dir, cspec_rev2), "incompatible epoch")
    h.assert_true(cp.exists())
    h.assert_true(cep.exists())

    let bad_prep = files.FilePath.from(coord_dir, "prepared", coord_dir.caps)?
    _CoordApp.write_raw(bad_prep, "bad")?
    _CoordApp.assert_err[(_CoordinatedStore | _StoreLocked)](
      h, _CoordinatedStorage.open(coord_dir, cspec), "invalid prepared file")
    h.assert_true(cp.exists())
    h.assert_true(cep.exists())

    for fname in ["current"; "prepared"].values() do
      let d = files.FilePath.mkdtemp(auth, "/tmp/fitz-cf-corrupt-")?
      h.dispose_when_done(_RemoveDir(d))
      let ls = _CoordinatedStorage.open(d, lspec) as _CoordinatedStore
      h.assert_true(ls.write_epoch(cid, 1, 0) is None)
      ls.dispose()
      let tp = files.FilePath.from(d, "pending", d.caps)?
      _CoordApp.write_raw(tp, "keep")?
      _CoordApp.write_raw(files.FilePath.from(d, fname, d.caps)?, "corrupt")?
      _CoordApp.assert_err[(_CoordinatedStore | _StoreLocked)](
        h, _CoordinatedStorage.open(d, lspec), "checkpoint / read")
      h.assert_true(tp.exists())
    end

    _test_open_invariants(h, auth, cspec, lspec, cid)?

    ifdef posix then
      for fname in ["epoch"; "current"; "prepared"; "pending"; "epoch.pending"]
        .values()
      do
        let d_sym = files.FilePath.mkdtemp(auth, "/tmp/fitz-cf-sym-")?
        h.dispose_when_done(_RemoveDir(d_sym))
        let tgt = files.FilePath.from(d_sym, "target", d_sym.caps)?
        _CoordApp.write_raw(tgt, "x")?
        let link = files.FilePath.from(d_sym, fname, d_sym.caps)?
        h.assert_eq[I32](0, @symlink(tgt.path.cstring(), link.path.cstring()))
        _CoordApp.assert_err[(_CoordinatedStore | _StoreLocked)](
          h,
          _CoordinatedStorage.open(d_sym, lspec),
          "invalid " + fname + " file")

        let d_brk = files.FilePath.mkdtemp(auth, "/tmp/fitz-cf-brk-")?
        h.dispose_when_done(_RemoveDir(d_brk))
        let blink = files.FilePath.from(d_brk, fname, d_brk.caps)?
        h.assert_eq[I32](
          0,
          @symlink("/nonexistent-fitz-target".cstring(), blink.path.cstring()))
        _CoordApp.assert_err[(_CoordinatedStore | _StoreLocked)](
          h,
          _CoordinatedStorage.open(d_brk, lspec),
          "invalid " + fname + " file")

        let d_fifo = files.FilePath.mkdtemp(auth, "/tmp/fitz-cf-fifo-")?
        h.dispose_when_done(_RemoveDir(d_fifo))
        let fifo = files.FilePath.from(d_fifo, fname, d_fifo.caps)?
        h.assert_eq[I32](0, @mkfifo(fifo.path.cstring(), 0x180))
        _CoordApp.assert_err[(_CoordinatedStore | _StoreLocked)](
          h,
          _CoordinatedStorage.open(d_fifo, lspec),
          "invalid " + fname + " file")
      end
    end

  fun _test_open_invariants(
    h: pt.TestHelper,
    auth: files.FileAuth,
    cspec: _CoordinatedSpec,
    lspec: _CoordinatedSpec,
    cid: _Bytes)
    ?
  =>
    let zd = _DigestBytes.zero()

    let d1 = files.FilePath.mkdtemp(auth, "/tmp/fitz-inv1-")?
    h.dispose_when_done(_RemoveDir(d1))
    let ep1 =
      _EpochFile.encode(
        _EpochRecord(_CoordConnectorRole, cid, 2, 1, cspec.spec_digest))
        as _Bytes
    _CoordApp.write_raw(files.FilePath.from(d1, "epoch", d1.caps)?, ep1)?
    let b1 = _MemImageBuf
    let w1 =
      _Image.writer_v2(
        b1,
        cspec.description,
        cspec.limits,
        _ImageMeta(1, 5, 2, zd),
        _CoordConnectorRole) as _ImageWriter
    h.assert_true(w1.section(0) is None)
    h.assert_true(w1.finish() is None)
    let cur1 = files.FilePath.from(d1, "current", d1.caps)?
    _CoordApp.write_raw(cur1, b1.bytes())?
    let p1 = files.FilePath.from(d1, "pending", d1.caps)?
    _CoordApp.write_raw(p1, "keep")?
    _CoordApp.assert_err[(_CoordinatedStore | _StoreLocked)](
      h, _CoordinatedStorage.open(d1, cspec), "incompatible checkpoint epoch")
    h.assert_true(p1.exists())

    let d2 = files.FilePath.mkdtemp(auth, "/tmp/fitz-inv2-")?
    h.dispose_when_done(_RemoveDir(d2))
    let ep2 =
      _EpochFile.encode(
        _EpochRecord(_CoordListenerRole, cid, 2, 0, lspec.spec_digest))
        as _Bytes
    _CoordApp.write_raw(files.FilePath.from(d2, "epoch", d2.caps)?, ep2)?
    let b2 = _MemImageBuf
    let w2 =
      _Image.writer_v2(
        b2,
        lspec.description,
        lspec.limits,
        _ImageMeta(1, 5, 3, zd),
        _CoordListenerRole) as _ImageWriter
    h.assert_true(w2.section(0) is None)
    h.assert_true(w2.finish() is None)
    let prep2 = files.FilePath.from(d2, "prepared", d2.caps)?
    _CoordApp.write_raw(prep2, b2.bytes())?
    _CoordApp.assert_err[(_CoordinatedStore | _StoreLocked)](
      h, _CoordinatedStorage.open(d2, lspec), "incompatible checkpoint epoch")

    // Listener current.commit_epoch (3) > ep.epoch (2).
    let d2b = files.FilePath.mkdtemp(auth, "/tmp/fitz-inv2b-")?
    h.dispose_when_done(_RemoveDir(d2b))
    _CoordApp.write_raw(files.FilePath.from(d2b, "epoch", d2b.caps)?, ep2)?
    let cur2b = files.FilePath.from(d2b, "current", d2b.caps)?
    _CoordApp.write_raw(cur2b, b2.bytes())?
    _CoordApp.assert_err[(_CoordinatedStore | _StoreLocked)](
      h, _CoordinatedStorage.open(d2b, lspec), "incompatible checkpoint epoch")

    let d3 = files.FilePath.mkdtemp(auth, "/tmp/fitz-inv3-")?
    h.dispose_when_done(_RemoveDir(d3))
    _CoordApp.write_raw(files.FilePath.from(d3, "epoch", d3.caps)?, ep2)?
    let b3 = _MemImageBuf
    let w3 =
      _Image.writer_v2(
        b3,
        lspec.description,
        lspec.limits,
        _ImageMeta(2, 5, 2, zd),
        _CoordListenerRole) as _ImageWriter
    h.assert_true(w3.section(0) is None)
    h.assert_true(w3.finish() is None)
    let prep3 = files.FilePath.from(d3, "prepared", d3.caps)?
    _CoordApp.write_raw(prep3, b3.bytes())?
    _CoordApp.assert_err[(_CoordinatedStore | _StoreLocked)](
      h, _CoordinatedStorage.open(d3, lspec), "invalid prepared file")

  fun _test_store_guards_and_pause(
    h: pt.TestHelper,
    auth: files.FileAuth,
    cspec: _CoordinatedSpec,
    lspec: _CoordinatedSpec,
    other_cspec: _CoordinatedSpec,
    other_lspec: _CoordinatedSpec,
    cid: _Bytes)
    ?
  =>
    let dir_c = files.FilePath.mkdtemp(auth, "/tmp/fitz-cf-c2-")?
    let dir_l = files.FilePath.mkdtemp(auth, "/tmp/fitz-cf-l2-")?
    h.dispose_when_done(_RemoveDir(dir_c))
    h.dispose_when_done(_RemoveDir(dir_l))
    let cs = _CoordinatedStorage.open(dir_c, cspec) as _CoordinatedStore
    let ls = _CoordinatedStorage.open(dir_l, lspec) as _CoordinatedStore
    try
      h.assert_true(_CoordinatedStorage.open(dir_c, cspec) is _StoreLocked)
      _CoordApp.assert_err[_ListenerDiskState](
        h, cs.listener_disk_state(), "wrong worker role")
      _CoordApp.assert_err[_ConnectorDiskState](
        h, ls.connector_disk_state(), "wrong worker role")
      _CoordApp.assert_err[None](h, cs.discard_prepared(), "wrong worker role")
      _CoordApp.assert_err[None](
        h, ls.discard_prepared(), "missing prepared file")

      h.assert_true(cs.write_epoch(cid, 1, 0) is None)
      _CoordApp.assert_err[_CoordRestore](
        h,
        cs.restore_current(
          2, _ImageMeta(1, 1, 1, _DigestBytes.zero()), None),
        "missing checkpoint")
      _CoordApp.assert_err[None](
        h, cs.write_epoch(cid, 1, 0), "non-monotonic epoch")
      let cid2 = _CryptoClusterIdGen()?
      _CoordApp.assert_err[None](
        h, cs.write_epoch(cid2, 2, 0), "cluster mismatch")
      _CoordApp.assert_err[None](
        h, ls.write_epoch(cid, 1, 1), "invalid epoch record")

      let cd_ep1: _Driver = _CoordApp.bind_fresh(cspec, 1)?
      let cd: _Driver = _CoordApp.bind_fresh(cspec, 2)?
      let wrong_cd: _Driver = _CoordApp.bind_fresh(other_cspec, 2)?
      let ld_ep1: _Driver = _CoordApp.bind_fresh(lspec, 1)?
      let ld: _Driver = _CoordApp.bind_fresh(lspec, 2)?
      let wrong_ld: _Driver = _CoordApp.bind_fresh(other_lspec, 2)?

      let p0 = cd.pause() as _DriverPause
      _CoordApp.assert_err[_CoordSnapshot](
        h,
        cs.commit_connector(cd, p0, 1, 1, _DigestBytes.zero()),
        "invalid checkpoint metadata")
      h.assert_true(cd.is_paused(p0))
      h.assert_true(cd.unpause(p0))

      let wire1 = _CoordApp.drive_transfer(cd, "k")?
      _CoordApp.drive_sink(ld, _CoordApp.strip_prefix(wire1)?)?
      _CoordApp.drive_transfer(cd_ep1, "k")?
      _CoordApp.drive_transfer(wrong_cd, "k")?
      let held = cd.pause() as _DriverPause

      // Mid-handshake (ep.epoch == 1, min_peer_epoch == 0) rejected.
      _CoordApp.assert_err[_CoordSnapshot](
        h,
        cs.commit_connector(cd, held, 1, 1, _DigestBytes.zero()),
        "invalid checkpoint metadata")
      h.assert_true(cd.is_paused(held))

      h.assert_true(cs.write_epoch(cid, 1, 1) is None)
      _CoordApp.assert_err[None](
        h, cs.write_epoch(cid, 2, 0), "non-monotonic epoch")
      h.assert_true(cs.write_epoch(cid, 2, 1) is None)
      _CoordApp.assert_err[_CoordSnapshot](
        h,
        cs.commit_connector(cd, held, 1, 1, _DigestBytes.zero()),
        "invalid checkpoint metadata")
      h.assert_true(cd.is_paused(held))
      h.assert_true(cs.write_epoch(cid, 2, 2) is None)
      _CoordApp.assert_err[None](
        h, cs.write_epoch(cid, 1, 1), "non-monotonic epoch")

      let ep1_held = cd_ep1.pause() as _DriverPause
      _CoordApp.assert_err[_CoordSnapshot](
        h,
        cs.commit_connector(cd_ep1, ep1_held, 1, 2, _DigestBytes.zero()),
        "incompatible checkpoint epoch")
      h.assert_true(cd_ep1.is_paused(ep1_held))
      h.assert_true(cd_ep1.unpause(ep1_held))

      let wrong_held = wrong_cd.pause() as _DriverPause
      _CoordApp.assert_err[_CoordSnapshot](
        h,
        cs.commit_connector(wrong_cd, wrong_held, 1, 2, _DigestBytes.zero()),
        "incompatible checkpoint description")
      h.assert_true(wrong_cd.is_paused(wrong_held))
      h.assert_true(wrong_cd.unpause(wrong_held))

      _CoordApp.assert_err[_CoordSnapshot](
        h,
        cs.commit_connector(cd, held, 1, 1, _DigestBytes.zero()),
        "invalid checkpoint metadata")
      h.assert_true(cd.is_paused(held))
      _CoordApp.assert_err[_CoordSnapshot](
        h,
        cs.commit_connector(cd, held, 2, 2, _DigestBytes.zero()),
        "invalid checkpoint metadata")
      h.assert_true(cd.is_paused(held))
      let short_d: _Bytes = recover val Array[U8].init(1, 31) end
      _CoordApp.assert_err[_CoordSnapshot](
        h,
        cs.commit_connector(cd, held, 1, 2, short_d),
        "invalid checkpoint metadata")
      h.assert_true(cd.is_paused(held))
      _CoordApp.assert_err[_CoordSnapshot](
        h,
        ls.commit_connector(cd, held, 1, 2, _DigestBytes.zero()),
        "wrong worker role")
      h.assert_true(cd.is_paused(held))

      let pend_dir = files.FilePath.from(dir_c, "pending", dir_c.caps)?
      h.assert_true(pend_dir.mkdir())
      _CoordApp.assert_err[_CoordSnapshot](
        h,
        cs.commit_connector(cd, held, 1, 2, _DigestBytes.zero()),
        "invalid pending file")
      h.assert_true(cd.is_paused(held))
      h.assert_true(pend_dir.remove())

      let prep =
        _Checkpoint._prepare_snapshot(cd, 64, 262_144 where held_pause = held)
          as _PreparedSnapshot
      let fail_out = _MemImageBuf(0)
      _CoordApp.assert_err[_Snapshot](
        h,
        prep._start_v2(
          fail_out, 1, 2, _DigestBytes.zero(), _CoordConnectorRole),
        "IO failed")
      h.assert_true(cd.is_paused(held))

      h.assert_true(cd.unpause(held))
      _CoordApp.assert_err[_CoordSnapshot](
        h,
        cs.commit_connector(cd, held, 1, 2, _DigestBytes.zero()),
        "driver not paused")

      _CoordApp.assert_err[(_CoordSnapshot | _DriverBusy)](
        h, ls.prepare_listener(ld, 1, 1, 1), "missing epoch")
      h.assert_true(ls.write_epoch(cid, 1, 0) is None)
      _CoordApp.assert_err[None](
        h, ls.write_epoch(cid, 1, 0), "non-monotonic epoch")
      h.assert_true(ls.write_epoch(cid, 2, 0) is None)
      _CoordApp.assert_err[None](
        h, ls.write_epoch(cid, 1, 0), "non-monotonic epoch")
      _CoordApp.assert_err[(_CoordSnapshot | _DriverBusy)](
        h, ls.prepare_listener(ld, 1, 0, 2), "invalid checkpoint metadata")
      _CoordApp.assert_err[(_CoordSnapshot | _DriverBusy)](
        h, ls.prepare_listener(ld, 1, 1, 1), "invalid checkpoint metadata")
      _CoordApp.assert_err[(_CoordSnapshot | _DriverBusy)](
        h, ls.prepare_listener(ld, 1, 2, 2), "position mismatch")
      h.assert_true(ld.idle())
      _CoordApp.assert_err[(_CoordSnapshot | _DriverBusy)](
        h,
        ls.prepare_listener(wrong_ld, 1, 1, 2),
        "incompatible checkpoint description")
      _CoordApp.assert_err[(_CoordSnapshot | _DriverBusy)](
        h,
        ls.prepare_listener(ld_ep1, 1, 1, 2),
        "incompatible checkpoint epoch")
      _CoordApp.assert_err[(_CoordSnapshot | _DriverBusy)](
        h, ls.prepare_listener(ld, 2, 1, 2), "invalid checkpoint metadata")

      _CoordApp.assert_err[(_CoordSnapshot | _DriverBusy)](
        h, cs.prepare_listener(ld, 1, 1, 2), "wrong worker role")
      let paused_ld = ld.pause() as _DriverPause
      _CoordApp.assert_err[(_CoordSnapshot | _DriverBusy)](
        h, ls.prepare_listener(ld, 1, 1, 2), "driver already paused")
      h.assert_true(ld.unpause(paused_ld))

      // Busy and stopped Listener drivers report _DriverBusy / driver stopped
      // before comparing position against original_frame.
      let busy_ld: _Driver = _CoordApp.bind_fresh(lspec, 2)?
      let busy_cd: _Driver = _CoordApp.bind_fresh(cspec, 2)?
      let bw = _CoordApp.drive_transfer(busy_cd, "z")?
      h.assert_true(busy_ld.start(_CoordApp.strip_prefix(bw)?) is None)
      h.assert_true(busy_ld.pending())
      h.assert_true(ls.prepare_listener(busy_ld, 1, 1, 2) is _DriverBusy)
      busy_ld.close()
      _CoordApp.assert_err[(_CoordSnapshot | _DriverBusy)](
        h, ls.prepare_listener(busy_ld, 1, 1, 2), "driver stopped")

      let ns_app = _CoordApp.filtered_keyed()
      let ns_cspec =
        ns_app._coordinated_spec("App", "rev/1", _CoordConnectorRole, 2)
          as _CoordinatedSpec
      let ns_lspec =
        ns_app._coordinated_spec("App", "rev/1", _CoordListenerRole, 2)
          as _CoordinatedSpec
      let dir_ns = files.FilePath.mkdtemp(auth, "/tmp/fitz-cf-ns-")?
      h.dispose_when_done(_RemoveDir(dir_ns))
      let ls_ns =
        _CoordinatedStorage.open(dir_ns, ns_lspec) as _CoordinatedStore
      try
        h.assert_true(ls_ns.write_epoch(cid, 1, 0) is None)
        let ncd: _Driver = _CoordApp.bind_fresh(ns_cspec, 1)?
        let nld: _Driver = _CoordApp.bind_fresh(ns_lspec, 1)?
        for w in ["a"; "b"].values() do
          for wire in _CoordApp.drive_transfers(ncd, w)?.values() do
            _CoordApp.drive_sink(nld, wire)?
          end
        end
        _CoordApp.assert_err[(_CoordSnapshot | _DriverBusy)](
          h, ls_ns.prepare_listener(nld, 1, 1, 1), "position behind driver")
        h.assert_true(nld.idle())
        let ns_snap1 = ls_ns.prepare_listener(nld, 1, 2, 1) as _CoordSnapshot
        _CoordApp.finish_snap(h, ns_snap1)?
        let ns_p1 = ns_snap1.pause() as _DriverPause
        h.assert_true(
          ls_ns.commit_prepared(nld, ns_p1, ns_snap1.meta()) is None)
        for w in ["c"; "d"].values() do
          for wire in _CoordApp.drive_transfers(ncd, w)?.values() do
            _CoordApp.drive_sink(nld, wire)?
          end
        end
        // cur.position (2) < requested position (3) < original_frame (4).
        _CoordApp.assert_err[(_CoordSnapshot | _DriverBusy)](
          h, ls_ns.prepare_listener(nld, 2, 3, 1), "position behind driver")
        h.assert_true(nld.idle())
      else error
      then
        ls_ns.dispose()
      end

      let lsnap = ls.prepare_listener(ld, 1, 1, 2, 1, 1) as _CoordSnapshot
      _CoordApp.assert_err[_ListenerDiskState](
        h, ls.listener_disk_state(), "store busy")
      _CoordApp.assert_err[None](h, ls.write_epoch(cid, 3, 0), "store busy")
      _CoordApp.assert_err[(_CoordSnapshot | _DriverBusy)](
        h, ls.prepare_listener(ld, 1, 1, 2), "store busy")
      let busy_lp = wrong_ld.pause() as _DriverPause
      _CoordApp.assert_err[_CoordSnapshot](
        h,
        ls.commit_connector(wrong_ld, busy_lp, 1, 2, _DigestBytes.zero()),
        "store busy")
      _CoordApp.assert_err[None](
        h,
        ls.commit_prepared(
          wrong_ld, busy_lp, _ImageMeta(1, 1, 2, _DigestBytes.zero())),
        "store busy")
      h.assert_true(wrong_ld.unpause(busy_lp))
      _CoordApp.assert_err[None](h, ls.discard_prepared(), "store busy")
      _CoordApp.assert_err[_CoordRestore](
        h,
        ls.restore_current(
          3, _ImageMeta(1, 1, 2, _DigestBytes.zero()), _DigestBytes.zero()),
        "store busy")
      _CoordApp.assert_err[_CoordRestore](
        h,
        ls.roll_forward_prepared(
          3, _ImageMeta(1, 1, 2, _DigestBytes.zero()), _DigestBytes.zero()),
        "store busy")
      _CoordApp.finish_snap(h, lsnap)?
      let lpause = lsnap.pause() as _DriverPause
      let ldig = lsnap.digest() as _Bytes
      let lmeta = lsnap.meta()

      _CoordApp.assert_err[None](
        h, ls.write_epoch(cid, 3, 0), "prepared checkpoint exists")
      _CoordApp.assert_err[_CoordRestore](
        h,
        ls.restore_current(3, lmeta, ldig),
        "prepared checkpoint exists")
      _CoordApp.assert_err[(_CoordSnapshot | _DriverBusy)](
        h,
        ls.prepare_listener(ld, 2, 2, 2),
        "prepared checkpoint already exists")

      _CoordApp.assert_err[_CoordRestore](
        h, ls.roll_forward_prepared(3, lmeta, short_d), "invalid digest")
      _CoordApp.assert_err[_CoordRestore](
        h,
        ls.roll_forward_prepared(
          3, _ImageMeta(1, 99, 2, _DigestBytes.zero()), ldig),
        "checkpoint metadata mismatch")

      _CoordApp.assert_err[None](
        h, cs.commit_prepared(ld, lpause, lmeta), "wrong worker role")
      _CoordApp.assert_err[None](
        h,
        ls.commit_prepared(
          ld, lpause, _ImageMeta(1, 99, 2, _DigestBytes.zero())),
        "prepared metadata mismatch")
      let wrong_pause = wrong_ld.pause() as _DriverPause
      _CoordApp.assert_err[None](
        h,
        ls.commit_prepared(wrong_ld, wrong_pause, lmeta),
        "incompatible checkpoint description")
      h.assert_true(wrong_ld.is_paused(wrong_pause))
      h.assert_true(wrong_ld.unpause(wrong_pause))
      let ep1_lpause = ld_ep1.pause() as _DriverPause
      _CoordApp.assert_err[None](
        h,
        ls.commit_prepared(ld_ep1, ep1_lpause, lmeta),
        "incompatible checkpoint epoch")
      h.assert_true(ld_ep1.unpause(ep1_lpause))
      let other_ld: _Driver = _CoordApp.bind_fresh(lspec, 2)?
      _CoordApp.assert_err[None](
        h, ls.commit_prepared(other_ld, lpause, lmeta), "driver not paused")
      let other_pause = other_ld.pause() as _DriverPause
      _CoordApp.assert_err[None](
        h,
        ls.commit_prepared(other_ld, other_pause, lmeta),
        "position mismatch")
      h.assert_true(other_ld.is_paused(other_pause))
      h.assert_true(other_ld.unpause(other_pause))
      h.assert_true(ls.prepared_meta() isnt None)

      h.assert_true(ls.commit_prepared(ld, lpause, lmeta) is None)
      _CoordApp.assert_err[None](
        h, ls.commit_prepared(ld, lpause, lmeta), "missing prepared checkpoint")

      let cp1 = cd.pause() as _DriverPause
      let csnap =
        cs.commit_connector(cd, cp1, 1, 2, ldig, 1, 1) as _CoordSnapshot
      _CoordApp.finish_snap(h, csnap)?
      let cmeta = csnap.meta()
      for bad_ep in [as U64: 0; 1; 2].values() do
        _CoordApp.assert_err[_CoordRestore](
          h, cs.restore_current(bad_ep, cmeta, None), "invalid epoch")
        _CoordApp.assert_err[_Restore](
          h,
          _Checkpoint.restore_v2(
            lspec, _MemImageBuf, bad_ep, lmeta, ldig, 64, 262_144),
          "invalid epoch")
      end
      _CoordApp.assert_err[_CoordRestore](
        h, cs.restore_current(3, cmeta, ldig), "invalid digest")
      _CoordApp.assert_err[_CoordRestore](
        h, ls.restore_current(3, lmeta, None), "invalid digest")
      _CoordApp.assert_err[_CoordRestore](
        h, ls.restore_current(3, lmeta, short_d), "invalid digest")
      _CoordApp.assert_err[_Restore](
        h,
        _Checkpoint.restore_v2(
          cspec, _MemImageBuf, 3, cmeta, ldig, 64, 262_144),
        "invalid digest")
      _CoordApp.assert_err[_Restore](
        h,
        _Checkpoint.restore_v2(
          lspec, _MemImageBuf, 3, lmeta, None, 64, 262_144),
        "invalid digest")
      _CoordApp.assert_err[_CoordRestore](
        h,
        ls.restore_current(
          3, _ImageMeta(1, 99, 2, _DigestBytes.zero()), ldig),
        "checkpoint metadata mismatch")
      _CoordApp.assert_err[_CoordRestore](
        h, ls.restore_current(3, lmeta, ldig, 0, 1), "invalid budget")

      let ab_rest =
        cs.restore_current(3, cmeta, None, 1, 1) as _CoordRestore
      h.assert_true(ab_rest.step() is _StepProgress)
      ab_rest.abort()
      _CoordApp.assert_err[(_StepProgress | _Driver iso)](
        h, ab_rest.step(), "restore aborted")
      h.assert_true(cs.connector_disk_state() isnt None)
      match cs.connector_disk_state()
      | let _: String => h.fail("store still busy after restore abort")
      end

      _CoordApp.assert_err[_CoordRestore](
        h, cs.roll_forward_prepared(3, lmeta, ldig), "wrong worker role")
      _CoordApp.assert_err[_CoordRestore](
        h,
        ls.roll_forward_prepared(3, lmeta, ldig),
        "missing prepared checkpoint")
    else error
    then
      cs.dispose()
      ls.dispose()
    end

    let closed_d: _Driver = _CoordApp.bind_fresh(lspec, 2)?
    let closed_p = closed_d.pause() as _DriverPause
    let closed_m = _ImageMeta(1, 1, 2, _DigestBytes.zero())
    _CoordApp.assert_err[_ConnectorDiskState](
      h, cs.connector_disk_state(), "store closed")
    _CoordApp.assert_err[_ListenerDiskState](
      h, ls.listener_disk_state(), "store closed")
    _CoordApp.assert_err[None](
      h, cs.write_epoch(cid, 3, 3), "store closed")
    _CoordApp.assert_err[(_CoordSnapshot | _DriverBusy)](
      h, ls.prepare_listener(closed_d, 1, 1, 2), "store closed")
    _CoordApp.assert_err[_CoordSnapshot](
      h,
      cs.commit_connector(closed_d, closed_p, 1, 2, _DigestBytes.zero()),
      "store closed")
    _CoordApp.assert_err[None](
      h, ls.commit_prepared(closed_d, closed_p, closed_m), "store closed")
    _CoordApp.assert_err[None](h, ls.discard_prepared(), "store closed")
    _CoordApp.assert_err[_CoordRestore](
      h, cs.restore_current(3, closed_m, None), "store closed")
    _CoordApp.assert_err[_CoordRestore](
      h,
      ls.roll_forward_prepared(3, closed_m, _DigestBytes.zero()),
      "store closed")
    h.assert_true(closed_d.unpause(closed_p))

  fun _test_hooks_and_reentrancy(
    h: pt.TestHelper,
    auth: files.FileAuth,
    cspec: _CoordinatedSpec,
    lspec: _CoordinatedSpec,
    cid: _Bytes)
    ?
  =>
    let dir_c = files.FilePath.mkdtemp(auth, "/tmp/fitz-hk-c-")?
    let dir_l = files.FilePath.mkdtemp(auth, "/tmp/fitz-hk-l-")?
    h.dispose_when_done(_RemoveDir(dir_c))
    h.dispose_when_done(_RemoveDir(dir_l))
    let chooks = _ScriptedCoordHooks
    let lhooks = _ScriptedCoordHooks
    let cs = _CoordinatedStorage.open(dir_c, cspec, chooks) as _CoordinatedStore
    let ls = _CoordinatedStorage.open(dir_l, lspec, lhooks) as _CoordinatedStore
    try
      h.assert_true(cs.write_epoch(cid, 1, 0) is None)
      h.assert_true(cs.write_epoch(cid, 1, 1) is None)
      h.assert_true(ls.write_epoch(cid, 1, 0) is None)
      h.assert_array_eq[String](["after_epoch_write"], lhooks.calls)
      lhooks.reset()
      chooks.reset()

      let cd: _Driver = _CoordApp.bind_fresh(cspec, 1)?
      let ld: _Driver = _CoordApp.bind_fresh(lspec, 1)?
      let w1 = _CoordApp.drive_transfer(cd, "k")?
      _CoordApp.drive_sink(ld, _CoordApp.strip_prefix(w1)?)?

      for where_fail in ["after_write"; "after_sync"].values() do
        chooks.reset(where_fail)
        let pt1 = cd.pause() as _DriverPause
        let s1 =
          cs.commit_connector(cd, pt1, 1, 1, _DigestBytes.zero())
            as _CoordSnapshot
        _CoordApp.assert_err[(_StepProgress | _StepDone)](
          h, s1.step(), "injected / " + where_fail)
        _CoordApp.assert_err[(_StepProgress | _StepDone)](
          h, s1.step(), "injected / " + where_fail)
        h.assert_true(cd.idle())
        h.assert_true(cs.current_meta() is None)
        let cp_f = files.FilePath.from(dir_c, "pending", dir_c.caps)?
        h.assert_false(cp_f.exists())
      end

      lhooks.reset()
      let ab_snap = ls.prepare_listener(ld, 1, 1, 1, 1, 1) as _CoordSnapshot
      h.assert_true(ab_snap.step() is _StepProgress)
      ab_snap.abort()
      _CoordApp.assert_err[(_StepProgress | _StepDone)](
        h, ab_snap.step(), "snapshot aborted")
      h.assert_true(ld.idle())
      h.assert_true(ls.prepared_meta() is None)
      let lp_f = files.FilePath.from(dir_l, "pending", dir_l.caps)?
      h.assert_false(lp_f.exists())

      // Mid-step work.snap.step() error cleans up "pending" and _active.
      let mid_ld: _Driver = _CoordApp.bind_fresh(lspec, 1)?
      let mid_cd: _Driver = _CoordApp.bind_fresh(cspec, 1)?
      let mid_w = _CoordApp.drive_transfer(mid_cd, "k")?
      _CoordApp.drive_sink(mid_ld, _CoordApp.strip_prefix(mid_w)?)?
      let mid_snap =
        ls.prepare_listener(mid_ld, 1, 1, 1, 1, 1) as _CoordSnapshot
      h.assert_true(mid_snap.step() is _StepProgress)
      mid_ld.close()
      _CoordApp.assert_err[(_StepProgress | _StepDone)](
        h, mid_snap.step(), "driver not paused")
      _CoordApp.assert_err[(_StepProgress | _StepDone)](
        h, mid_snap.step(), "driver not paused")
      h.assert_false(lp_f.exists())
      match ls.listener_disk_state()
      | let _: String => h.fail("store still busy after mid-step snap failure")
      end

      lhooks.reset("", "after_write")
      let ls_ok = ls.prepare_listener(ld, 1, 1, 1) as _CoordSnapshot
      lhooks.reenter_step_snap = ls_ok
      _CoordApp.finish_snap(h, ls_ok)?
      h.assert_eq[String](
        "checkpoint / write / snapshot publish in progress",
        lhooks.reenter_err as String)
      _CoordApp.assert_err[(_StepProgress | _StepDone)](
        h, ls_ok.step(), "snapshot already finished")
      h.assert_array_eq[String](
        ["after_write"; "after_sync"; "after_rename"; "after_publish"],
        lhooks.calls)
      let lp_tok = ls_ok.pause() as _DriverPause
      h.assert_true(ld.unpause(lp_tok))
      lhooks.reset()
      h.assert_true(ls.discard_prepared() is None)
      h.assert_array_eq[String](["after_discard_prepared"], lhooks.calls)

      chooks.reset("after_rename")
      let pt2 = cd.pause() as _DriverPause
      let cs_pr =
        cs.commit_connector(cd, pt2, 1, 1, _DigestBytes.zero())
          as _CoordSnapshot
      _CoordApp.assert_err[(_StepProgress | _StepDone)](
        h, cs_pr.step(), "injected / after_rename")
      h.assert_true(cd.idle())
      h.assert_true(cs_pr.digest() is None)
      h.assert_true(cs.current_meta() isnt None)

      let cd_cl: _Driver = _CoordApp.bind_fresh(cspec, 1)?
      _CoordApp.drive_transfer(cd_cl, "a")?
      _CoordApp.drive_transfer(cd_cl, "b")?
      chooks.reset("", "after_rename")
      chooks.close_driver = cd_cl
      let pt_cl = cd_cl.pause() as _DriverPause
      let cs_cl =
        cs.commit_connector(cd_cl, pt_cl, 2, 1, _DigestBytes.zero())
          as _CoordSnapshot
      _CoordApp.assert_err[(_StepProgress | _StepDone)](
        h, cs_cl.step(), "driver not paused")
      h.assert_true(cs_cl.digest() is None)
      h.assert_array_eq[String](
        ["after_write"; "after_sync"; "after_rename"], chooks.calls)

      lhooks.reset("after_publish")
      let ls_ap = ls.prepare_listener(ld, 1, 1, 1) as _CoordSnapshot
      _CoordApp.assert_err[(_StepProgress | _StepDone)](
        h, ls_ap.step(), "injected / after_publish")
      h.assert_true(ld.idle())
      h.assert_true(ls_ap.pause() is None)
      h.assert_true(ls_ap.digest() is None)
      h.assert_true(ls.prepared_meta() isnt None)
      let lp_meta = ls.prepared_meta() as _ImageMeta
      let lp2 = ld.pause() as _DriverPause
      lhooks.reset()
      h.assert_true(ls.commit_prepared(ld, lp2, lp_meta) is None)
      h.assert_array_eq[String](["after_commit_rename"], lhooks.calls)

      let w2 = _CoordApp.drive_transfer(cd, "m")?
      _CoordApp.drive_sink(ld, _CoordApp.strip_prefix(w2)?)?
      lhooks.reset("", "after_write")
      let ls_reab = ls.prepare_listener(ld, 2, 2, 1) as _CoordSnapshot
      lhooks.reenter_abort_snap = ls_reab
      _CoordApp.assert_err[(_StepProgress | _StepDone)](
        h, ls_reab.step(), "snapshot aborted")
      h.assert_true(ld.idle())
      h.assert_true(ls.prepared_meta() is None)
      let lp_f2 = files.FilePath.from(dir_l, "pending", dir_l.caps)?
      h.assert_false(lp_f2.exists())

      let ld_close1: _Driver = _CoordApp.bind_fresh(lspec, 1)?
      let cd_tmp1: _Driver = _CoordApp.bind_fresh(cspec, 1)?
      for w in ["p"; "q"].values() do
        let wt = _CoordApp.drive_transfer(cd_tmp1, w)?
        _CoordApp.drive_sink(ld_close1, _CoordApp.strip_prefix(wt)?)?
      end
      lhooks.reset("", "after_rename")
      lhooks.close_driver = ld_close1
      let ls_cl1 = ls.prepare_listener(ld_close1, 2, 2, 1) as _CoordSnapshot
      _CoordApp.assert_err[(_StepProgress | _StepDone)](
        h, ls_cl1.step(), "driver not paused")
      h.assert_array_eq[String](
        ["after_write"; "after_sync"; "after_rename"], lhooks.calls)
      h.assert_true(ls.discard_prepared() is None)

      let ld_close2: _Driver = _CoordApp.bind_fresh(lspec, 1)?
      let cd_tmp2: _Driver = _CoordApp.bind_fresh(cspec, 1)?
      for w in ["p"; "q"].values() do
        let wt = _CoordApp.drive_transfer(cd_tmp2, w)?
        _CoordApp.drive_sink(ld_close2, _CoordApp.strip_prefix(wt)?)?
      end
      lhooks.reset("", "after_publish")
      lhooks.close_driver = ld_close2
      let ls_cl2 = ls.prepare_listener(ld_close2, 2, 2, 1) as _CoordSnapshot
      _CoordApp.assert_err[(_StepProgress | _StepDone)](
        h, ls_cl2.step(), "driver not paused")
      h.assert_true(ls_cl2.pause() is None)
      h.assert_true(ls_cl2.digest() is None)
      h.assert_array_eq[String](
        ["after_write"; "after_sync"; "after_rename"; "after_publish"],
        lhooks.calls)
    else error
    then
      cs.dispose()
      ls.dispose()
    end

    let dir_cb = files.FilePath.mkdtemp(auth, "/tmp/fitz-hk-cb-")?
    h.dispose_when_done(_RemoveDir(dir_cb))
    var cb_dig: _Bytes = _DigestBytes.zero()
    let cb_meta = _ImageMeta(1, 1, 1, _DigestBytes.zero())
    let ls_cb1 = _CoordinatedStorage.open(dir_cb, lspec) as _CoordinatedStore
    try
      h.assert_true(ls_cb1.write_epoch(cid, 1, 0) is None)
      let c_tmp: _Driver = _CoordApp.bind_fresh(cspec, 1)?
      let ld: _Driver = _CoordApp.bind_fresh(lspec, 1)?
      let wire = _CoordApp.drive_transfer(c_tmp, "z")?
      _CoordApp.drive_sink(ld, _CoordApp.strip_prefix(wire)?)?
      let snap = ls_cb1.prepare_listener(ld, 1, 1, 1) as _CoordSnapshot
      _CoordApp.finish_snap(h, snap)?
      cb_dig = snap.digest() as _Bytes
      h.assert_true(ld.unpause(snap.pause() as _DriverPause))
    else error
    then
      ls_cb1.dispose()
    end
    _CoordApp.corrupt_file_tail(
      files.FilePath.from(dir_cb, "prepared", dir_cb.caps)?)?
    let ls_cb2 = _CoordinatedStorage.open(dir_cb, lspec) as _CoordinatedStore
    try
      h.assert_true(ls_cb2.prepared_meta() isnt None)
      let cb_rf =
        ls_cb2.roll_forward_prepared(2, cb_meta, cb_dig) as _CoordRestore
      _CoordApp.assert_err[(_StepProgress | _Driver iso)](
        h, cb_rf.step(), "checkpoint / read")
      h.assert_true(cb_rf.meta() is None)
      h.assert_true(cb_rf.digest() is None)
      h.assert_true(ls_cb2.prepared_meta() isnt None)
      h.assert_true(ls_cb2.current_meta() is None)
      match ls_cb2.listener_disk_state()
      | let _: String => h.fail("store still busy after corrupt restore")
      end
    else error
    then
      ls_cb2.dispose()
    end

    let dir_rf = files.FilePath.mkdtemp(auth, "/tmp/fitz-hk-rf-")?
    h.dispose_when_done(_RemoveDir(dir_rf))
    let rf_hooks = _ScriptedCoordHooks
    let ls_rf =
      _CoordinatedStorage.open(dir_rf, lspec, rf_hooks) as _CoordinatedStore
    var prep_digest: _Bytes = _DigestBytes.zero()
    let prep_meta = _ImageMeta(1, 1, 2, _DigestBytes.zero())
    try
      h.assert_true(ls_rf.write_epoch(cid, 2, 0) is None)
      let c_tmp: _Driver = _CoordApp.bind_fresh(cspec, 2)?
      let ld: _Driver = _CoordApp.bind_fresh(lspec, 2)?
      let wire = _CoordApp.drive_transfer(c_tmp, "z")?
      _CoordApp.drive_sink(ld, _CoordApp.strip_prefix(wire)?)?
      let snap = ls_rf.prepare_listener(ld, 1, 1, 2) as _CoordSnapshot
      _CoordApp.finish_snap(h, snap)?
      prep_digest = snap.digest() as _Bytes
      h.assert_true(ld.unpause(snap.pause() as _DriverPause))

      for bad_ep in [as U64: 0; 1; 2].values() do
        _CoordApp.assert_err[_CoordRestore](
          h,
          ls_rf.roll_forward_prepared(bad_ep, prep_meta, prep_digest),
          "invalid epoch")
      end

      let wrong_d: _Bytes = recover val Array[U8].init(0xAA, 32) end
      let bad_rf =
        ls_rf.roll_forward_prepared(3, prep_meta, wrong_d) as _CoordRestore
      _CoordApp.assert_err[(_StepProgress | _Driver iso)](
        h, bad_rf.step(), "digest mismatch")
      _CoordApp.assert_err[(_StepProgress | _Driver iso)](
        h, bad_rf.step(), "digest mismatch")
      h.assert_true(ls_rf.prepared_meta() isnt None)
      h.assert_true(ls_rf.current_meta() is None)

      rf_hooks.reset("before_rollforward_rename", "before_rollforward_rename")
      let h_rf =
        ls_rf.roll_forward_prepared(3, prep_meta, prep_digest) as _CoordRestore
      rf_hooks.reenter_step_rest = h_rf
      _CoordApp.assert_err[(_StepProgress | _Driver iso)](
        h, h_rf.step(), "injected / before_rollforward_rename")
      h.assert_eq[String](
        "checkpoint / read / restore finalizing",
        rf_hooks.reenter_err as String)
      h.assert_true(ls_rf.prepared_meta() isnt None)
      h.assert_true(ls_rf.current_meta() is None)
    else error
    then
      ls_rf.dispose()
    end

    let rf_hooks2 = _ScriptedCoordHooks("", "after_rollforward_rename")
    let ls_rf2 =
      _CoordinatedStorage.open(dir_rf, lspec, rf_hooks2) as _CoordinatedStore
    try
      h.assert_true(ls_rf2.prepared_meta() isnt None)
      h.assert_true(ls_rf2.current_meta() is None)
      let ab_rf =
        ls_rf2.roll_forward_prepared(3, prep_meta, prep_digest) as _CoordRestore
      rf_hooks2.reenter_abort_rest = ab_rf
      _CoordApp.assert_err[(_StepProgress | _Driver iso)](
        h, ab_rf.step(), "restore aborted")
      _CoordApp.assert_err[(_StepProgress | _Driver iso)](
        h, ab_rf.step(), "restore aborted")
      h.assert_true(ab_rf.meta() is None)
      h.assert_true(ab_rf.digest() is None)
      h.assert_true(ls_rf2.prepared_meta() is None)
      h.assert_true(ls_rf2.current_meta() isnt None)
    else error
    then
      ls_rf2.dispose()
    end

    let ls_rf3 = _CoordinatedStorage.open(dir_rf, lspec) as _CoordinatedStore
    try
      h.assert_true(ls_rf3.prepared_meta() is None)
      h.assert_true((ls_rf3.current_meta() as _ImageMeta).matches(prep_meta))
      let done_rest =
        ls_rf3.restore_current(3, prep_meta, prep_digest) as _CoordRestore
      _CoordApp.finish_restore(h, done_rest)?
      _CoordApp.assert_err[(_StepProgress | _Driver iso)](
        h, done_rest.step(), "restore already finished")
    else error
    then
      ls_rf3.dispose()
    end

    let dir_disp = files.FilePath.mkdtemp(auth, "/tmp/fitz-hk-disp-")?
    h.dispose_when_done(_RemoveDir(dir_disp))
    let dhooks = _ScriptedCoordHooks("", "after_publish")
    let cs_d =
      _CoordinatedStorage.open(dir_disp, cspec, dhooks) as _CoordinatedStore
    dhooks.reenter_dispose = cs_d
    h.assert_true(cs_d.write_epoch(cid, 1, 0) is None)
    h.assert_true(cs_d.write_epoch(cid, 1, 1) is None)
    let cd_d: _Driver = _CoordApp.bind_fresh(cspec, 1)?
    _CoordApp.drive_transfer(cd_d, "w")?
    let pt_d = cd_d.pause() as _DriverPause
    let s_d =
      cs_d.commit_connector(cd_d, pt_d, 1, 1, _DigestBytes.zero())
        as _CoordSnapshot
    _CoordApp.assert_err[(_StepProgress | _StepDone)](
      h, s_d.step(), "snapshot aborted")
    h.assert_true(cd_d.idle())
    _CoordApp.assert_err[_ConnectorDiskState](
      h, cs_d.connector_disk_state(), "store closed")

class \nodoc\ iso _TestRecoveryPlanner is pt.UnitTest
  fun name(): String => "coord/recovery-planner"

  fun apply(h: pt.TestHelper) ? =>
    let cid: _Bytes = recover val Array[U8].init(0x11, 16) end
    let cid2: _Bytes = recover val Array[U8].init(0x22, 16) end
    let sd: _Bytes = recover val Array[U8].init(0x33, 32) end
    let pd: _Bytes = recover val Array[U8].init(0x44, 32) end
    let zd = _DigestBytes.zero()
    let short_d: _Bytes = recover val Array[U8].init(0x44, 31) end
    let gen = _FixedClusterGen(cid)

    let fresh_c = _ConnectorDiskState(None, None)
    let fresh_l = _ListenerDiskState(None, None, None)

    let p1 = _RecoveryPlanner.plan(fresh_c, fresh_l, gen) as _RecoveryPlan
    h.assert_eq[U64](1, p1.active_epoch)
    h.assert_true(p1.action is _ActionFresh)
    let v1 =
      _RecoveryPlanner.validate_listener(
        fresh_l, true, _RecoverMsg(p1.cluster_id, p1.active_epoch, p1.action))
    h.assert_true(v1 is _ActionFresh)

    _CoordApp.assert_reject(
      h,
      _RecoveryPlanner.plan(fresh_c, fresh_l, _FixedClusterGen(cid, true)),
      "cannot generate cluster id")
    let zero_cid: _Bytes = recover val Array[U8].init(0, 16) end
    _CoordApp.assert_reject(
      h,
      _RecoveryPlanner.plan(fresh_c, fresh_l, _FixedClusterGen(zero_cid)),
      "invalid cluster id")

    let c_ep1_mid =
      _ConnectorDiskState(
        _EpochRecord(_CoordConnectorRole, cid, 1, 0, sd), None)
    let p_mid = _RecoveryPlanner.plan(c_ep1_mid, fresh_l, gen) as _RecoveryPlan
    h.assert_eq[U64](2, p_mid.active_epoch)
    h.assert_true(p_mid.action is _ActionFresh)
    let v_mid =
      _RecoveryPlanner.validate_listener(
        fresh_l,
        true,
        _RecoverMsg(p_mid.cluster_id, p_mid.active_epoch, p_mid.action))
    h.assert_true(v_mid is _ActionFresh)

    let c_mid_max =
      _ConnectorDiskState(
        _EpochRecord(_CoordConnectorRole, cid, U64.max_value(), 0, sd), None)
    _CoordApp.assert_reject(
      h, _RecoveryPlanner.plan(c_mid_max, fresh_l, gen), "epoch overflow")

    _CoordApp.assert_reject(
      h,
      _RecoveryPlanner.validate_listener(
        fresh_l, true, _RecoverMsg(cid, 0, _ActionFresh)),
      "stale epoch")
    _CoordApp.assert_reject(
      h,
      _RecoveryPlanner.validate_listener(
        fresh_l, true, _RecoverMsg(cid, 1, _ActionDiscardPreparedAndFresh)),
      "inconsistent state")
    _CoordApp.assert_reject(
      h,
      _RecoveryPlanner.validate_listener(
        fresh_l, true, _RecoverMsg(zero_cid, 1, _ActionFresh)),
      "invalid cluster id")

    // Wiped peer and stale backups with 0 intervening checkpoints.
    let c_ep1_done =
      _ConnectorDiskState(
        _EpochRecord(_CoordConnectorRole, cid, 1, 1, sd), None)
    _CoordApp.assert_reject(
      h, _RecoveryPlanner.plan(c_ep1_done, fresh_l, gen), "stale epoch")
    let l_ep1 =
      _ListenerDiskState(
        _EpochRecord(_CoordListenerRole, cid, 1, 0, sd), None, None)
    _CoordApp.assert_reject(
      h, _RecoveryPlanner.plan(fresh_c, l_ep1, gen), "stale epoch")
    let l_ep2 =
      _ListenerDiskState(
        _EpochRecord(_CoordListenerRole, cid, 2, 0, sd), None, None)
    _CoordApp.assert_reject(
      h, _RecoveryPlanner.plan(c_ep1_done, l_ep2, gen), "stale epoch")
    let c_ep2_done =
      _ConnectorDiskState(
        _EpochRecord(_CoordConnectorRole, cid, 2, 2, sd), None)
    _CoordApp.assert_reject(
      h, _RecoveryPlanner.plan(c_ep2_done, l_ep1, gen), "stale epoch")

    // Mid-handshake Connector rollback with Listener checkpoint prepared or
    // committed at epoch > c.min_peer_epoch must reject as stale epoch.
    let l_ep1_prep =
      _ListenerDiskState(
        _EpochRecord(_CoordListenerRole, cid, 1, 0, sd),
        None,
        _ImageMeta(1, 10, 1, zd))
    _CoordApp.assert_reject(
      h, _RecoveryPlanner.plan(c_ep1_mid, l_ep1_prep, gen), "stale epoch")
    let c_ep2_mid =
      _ConnectorDiskState(
        _EpochRecord(_CoordConnectorRole, cid, 2, 1, sd),
        _ImageMeta(1, 10, 1, pd))
    let l_ep2_prep =
      _ListenerDiskState(
        _EpochRecord(_CoordListenerRole, cid, 2, 0, sd),
        _ImageMeta(1, 10, 1, zd),
        _ImageMeta(2, 20, 2, zd))
    _CoordApp.assert_reject(
      h, _RecoveryPlanner.plan(c_ep2_mid, l_ep2_prep, gen), "stale epoch")
    let l_ep2_cur =
      _ListenerDiskState(
        _EpochRecord(_CoordListenerRole, cid, 2, 0, sd),
        _ImageMeta(2, 20, 2, zd),
        None)
    _CoordApp.assert_reject(
      h, _RecoveryPlanner.plan(c_ep2_mid, l_ep2_cur, gen), "stale epoch")

    // Valid mid-handshake recovery when min_peer < l_ep <= c_ep and all
    // checkpoints have commit_epoch <= min_peer.
    let p_mid_eq1 =
      _RecoveryPlanner.plan(c_ep1_mid, l_ep1, gen) as _RecoveryPlan
    h.assert_eq[U64](2, p_mid_eq1.active_epoch)
    h.assert_true(p_mid_eq1.action is _ActionFresh)
    let l_ep2_cp1 =
      _ListenerDiskState(
        _EpochRecord(_CoordListenerRole, cid, 2, 0, sd),
        _ImageMeta(1, 10, 1, zd),
        None)
    let p_mid_cp1 =
      _RecoveryPlanner.plan(c_ep2_mid, l_ep2_cp1, gen) as _RecoveryPlan
    h.assert_eq[U64](3, p_mid_cp1.active_epoch)
    let a_mid_cp1 = p_mid_cp1.action as _ActionRestoreCurrent
    h.assert_eq[U64](1, a_mid_cp1.cp_id)
    h.assert_eq[U64](10, a_mid_cp1.position)
    h.assert_eq[U64](1, a_mid_cp1.commit_epoch)

    for stale_ep in [as U64: 0; 1; 2].values() do
      _CoordApp.assert_reject(
        h,
        _RecoveryPlanner.validate_listener(
          l_ep2, true, _RecoverMsg(cid, stale_ep, _ActionFresh)),
        "stale epoch")
    end

    let l_other_cid =
      _ListenerDiskState(
        _EpochRecord(_CoordListenerRole, cid2, 1, 0, sd), None, None)
    _CoordApp.assert_reject(
      h,
      _RecoveryPlanner.plan(c_ep1_done, l_other_cid, gen),
      "cluster mismatch")
    let c_max =
      _ConnectorDiskState(
        _EpochRecord(_CoordConnectorRole, cid, U64.max_value(), 1, sd), None)
    _CoordApp.assert_reject(
      h, _RecoveryPlanner.plan(c_max, l_ep1, gen), "epoch overflow")

    let ce2 = _EpochRecord(_CoordConnectorRole, cid, 2, 1, sd)
    let le2 = _EpochRecord(_CoordListenerRole, cid, 2, 0, sd)
    let bad_c_states: Array[_ConnectorDiskState] =
      [ _ConnectorDiskState(None, _ImageMeta(1, 1, 1, pd))
        _ConnectorDiskState(
          _EpochRecord(_CoordListenerRole, cid, 1, 0, sd), None)
        _ConnectorDiskState(ce2, _ImageMeta(1, 0, 1, pd))
        _ConnectorDiskState(ce2, _ImageMeta(1, 5, 2, pd)) ]
    for bc in bad_c_states.values() do
      _CoordApp.assert_reject(
        h, _RecoveryPlanner.plan(bc, l_ep1, gen), "inconsistent state")
    end

    let bad_l_states: Array[_ListenerDiskState] =
      [ _ListenerDiskState(None, _ImageMeta(1, 1, 1, zd), None)
        _ListenerDiskState(None, None, _ImageMeta(1, 1, 1, zd))
        _ListenerDiskState(
          _EpochRecord(_CoordConnectorRole, cid, 1, 0, sd), None, None)
        _ListenerDiskState(
          _EpochRecord(_CoordListenerRole, cid, 1, 1, sd), None, None)
        _ListenerDiskState(le2, _ImageMeta(1, 5, 1, pd), None)
        _ListenerDiskState(le2, _ImageMeta(1, 5, 3, zd), None)
        _ListenerDiskState(le2, None, _ImageMeta(1, 5, 1, pd))
        _ListenerDiskState(le2, None, _ImageMeta(1, 0, 1, zd))
        _ListenerDiskState(le2, None, _ImageMeta(1, 5, 3, zd))
        _ListenerDiskState(le2, None, _ImageMeta(2, 5, 1, zd))
        _ListenerDiskState(
          le2, _ImageMeta(1, 10, 2, zd), _ImageMeta(3, 15, 2, zd))
        _ListenerDiskState(
          le2, _ImageMeta(1, 10, 2, zd), _ImageMeta(2, 10, 2, zd))
        _ListenerDiskState(
          le2, _ImageMeta(1, 10, 2, zd), _ImageMeta(2, 11, 1, zd))
        _ListenerDiskState(
          le2,
          _ImageMeta(U64.max_value(), 10, 1, zd),
          _ImageMeta(1, 20, 2, zd)) ]
    for bl in bad_l_states.values() do
      _CoordApp.assert_reject(
        h, _RecoveryPlanner.plan(c_ep2_done, bl, gen), "inconsistent state")
      _CoordApp.assert_reject(
        h,
        _RecoveryPlanner.validate_listener(
          bl, true, _RecoverMsg(cid, 3, _ActionFresh)),
        "inconsistent state")
    end

    let ce_ok = _EpochRecord(_CoordConnectorRole, cid, 5, 5, sd)
    let le_ok = _EpochRecord(_CoordListenerRole, cid, 5, 0, sd)
    _CoordApp.assert_reject(
      h,
      _RecoveryPlanner.plan(
        _ConnectorDiskState(ce_ok, None),
        _ListenerDiskState(le_ok, _ImageMeta(1, 5, 1, zd), None),
        gen),
      "inconsistent state")
    _CoordApp.assert_reject(
      h,
      _RecoveryPlanner.plan(
        _ConnectorDiskState(ce_ok, _ImageMeta(1, 5, 1, pd)),
        _ListenerDiskState(le_ok, None, None),
        gen),
      "inconsistent state")
    _CoordApp.assert_reject(
      h,
      _RecoveryPlanner.plan(
        _ConnectorDiskState(ce_ok, _ImageMeta(1, 5, 1, pd)),
        _ListenerDiskState(le_ok, _ImageMeta(1, 6, 1, zd), None),
        gen),
      "inconsistent state")
    _CoordApp.assert_reject(
      h,
      _RecoveryPlanner.plan(
        _ConnectorDiskState(ce_ok, _ImageMeta(3, 20, 2, pd)),
        _ListenerDiskState(
          le_ok, _ImageMeta(1, 10, 1, zd), _ImageMeta(2, 15, 2, zd)),
        gen),
      "inconsistent state")
    let p_max_cp =
      _RecoveryPlanner.plan(
        _ConnectorDiskState(ce_ok, _ImageMeta(U64.max_value(), 20, 2, pd)),
        _ListenerDiskState(
          le_ok, _ImageMeta(U64.max_value(), 20, 2, zd), None),
        gen) as _RecoveryPlan
    h.assert_eq[U64](
      U64.max_value(), (p_max_cp.action as _ActionRestoreCurrent).cp_id)
    _CoordApp.assert_reject(
      h,
      _RecoveryPlanner.plan(
        _ConnectorDiskState(ce_ok, _ImageMeta(1, 20, 2, pd)),
        _ListenerDiskState(
          le_ok,
          _ImageMeta(U64.max_value(), 10, 1, zd),
          _ImageMeta(1, 20, 2, zd)),
        gen),
      "inconsistent state")
    _CoordApp.assert_reject(
      h,
      _RecoveryPlanner.validate_listener(
        _ListenerDiskState(
          le_ok,
          _ImageMeta(U64.max_value(), 10, 1, zd),
          _ImageMeta(1, 20, 2, zd)),
        true,
        _RecoverMsg(cid, 6, _ActionRollForwardPrepared(1, 20, 2, pd))),
      "inconsistent state")

    // Generate min_peer and l_ep independently across all 4 valid epoch
    // orderings: min_peer == l_ep == c_ep, min_peer == l_ep < c_ep,
    // min_peer < l_ep == c_ep, and min_peer < l_ep < c_ep.
    let combo =
      recover val
        let ep_gen =
          pt.Generators.frequency[U64](
            [ (3, pt.Generators.u64(1, 8))
              (1, pt.Generators.unit[U64](U64.max_value() - 1)) ])
        let cp_gen =
          pt.Generators.frequency[U64](
            [ (3, pt.Generators.u64(1, 50))
              (1, pt.Generators.unit[U64](U64.max_value() - 1)) ])
        let pos_gen =
          pt.Generators.frequency[U64](
            [ (3, pt.Generators.u64(1, 10_000))
              (1, pt.Generators.unit[U64](1))
              (1, pt.Generators.unit[U64](U64.max_value() - 7)) ])
        pt.Generators.zip4[U8, U64, U64, U64](
          pt.Generators.u8(0, 23), ep_gen, cp_gen, pos_gen)
      end
    h.for_all[(U8, U64, U64, U64)](combo)(
      {(tuple, check) =>
        (let raw_kind, let c_ep, let cp1, let pos1) = tuple
        let kind = raw_kind % 6
        let ep_mode = raw_kind / 6
        (let min_peer: U64, let l_ep: U64) =
          match ep_mode
          | 0 => (c_ep, c_ep)
          | 1 =>
            let mp = if c_ep > 1 then c_ep - 1 else 1 end
            (mp, mp)
          | 2 =>
            let mp =
              if c_ep > 1 then c_ep - 1
              elseif kind == 0 then 0
              else 1
              end
            (mp, c_ep)
          else
            if c_ep >= 3 then (c_ep - 2, c_ep - 1)
            elseif c_ep == 2 then (1, 2)
            else (1, 1)
            end
          end
        let ce = _EpochRecord(_CoordConnectorRole, cid, c_ep, min_peer, sd)
        let le = _EpochRecord(_CoordListenerRole, cid, l_ep, 0, sd)
        let c1_ep: U64 = if min_peer > 1 then min_peer - 1 else 1 end
        let c2_ep: U64 = if min_peer > 0 then min_peer else 1 end
        let m1_c = _ImageMeta(cp1, pos1, c1_ep, pd)
        let m1_l = _ImageMeta(cp1, pos1, c1_ep, zd)
        let cp2 = cp1 + 1
        let pos2 = pos1 + 7
        let m2_c = _ImageMeta(cp2, pos2, c2_ep, pd)
        let m2_l = _ImageMeta(cp2, pos2, c2_ep, zd)
        let m_first_c = _ImageMeta(1, pos1, c2_ep, pd)
        let m_first_l = _ImageMeta(1, pos1, c2_ep, zd)

        (let cs, let ls) =
          match kind
          | 0 =>
            (_ConnectorDiskState(ce, None), _ListenerDiskState(le, None, None))
          | 1 =>
            (_ConnectorDiskState(ce, None),
              _ListenerDiskState(le, None, m_first_l))
          | 2 =>
            (_ConnectorDiskState(ce, m1_c), _ListenerDiskState(le, m1_l, None))
          | 3 =>
            (_ConnectorDiskState(ce, m1_c), _ListenerDiskState(le, m1_l, m2_l))
          | 4 =>
            (_ConnectorDiskState(ce, m_first_c),
              _ListenerDiskState(le, None, m_first_l))
          else
            (_ConnectorDiskState(ce, m2_c), _ListenerDiskState(le, m1_l, m2_l))
          end

        match \exhaustive\ _RecoveryPlanner.plan(cs, ls, gen)
        | let p: _RecoveryPlan =>
          check.assert_eq[U64](c_ep + 1, p.active_epoch)
          check.assert_true(_DigestBytes.equal(cid, p.cluster_id))
          match (kind, p.action)
          | (0, _ActionFresh) => None
          | (1, _ActionDiscardPreparedAndFresh) => None
          | (2, let a: _ActionRestoreCurrent) =>
            check.assert_eq[U64](cp1, a.cp_id)
            check.assert_eq[U64](pos1, a.position)
            check.assert_eq[U64](c1_ep, a.commit_epoch)
            check.assert_true(
              _DigestBytes.equal(pd, a.expected_listener_digest))
          | (3, let a: _ActionDiscardPreparedAndRestoreCurrent) =>
            check.assert_eq[U64](cp1, a.cp_id)
            check.assert_eq[U64](pos1, a.position)
            check.assert_eq[U64](c1_ep, a.commit_epoch)
            check.assert_true(
              _DigestBytes.equal(pd, a.expected_listener_digest))
          | (4, let a: _ActionRollForwardPrepared) =>
            check.assert_eq[U64](1, a.cp_id)
            check.assert_eq[U64](pos1, a.position)
            check.assert_eq[U64](c2_ep, a.commit_epoch)
            check.assert_true(
              _DigestBytes.equal(pd, a.expected_listener_digest))
          | (5, let a: _ActionRollForwardPrepared) =>
            check.assert_eq[U64](cp2, a.cp_id)
            check.assert_eq[U64](pos2, a.position)
            check.assert_eq[U64](c2_ep, a.commit_epoch)
            check.assert_true(
              _DigestBytes.equal(pd, a.expected_listener_digest))
          else
            check.fail("unexpected action variant for kind " + kind.string())
          end

          let msg = _RecoverMsg(p.cluster_id, p.active_epoch, p.action)
          match _RecoveryPlanner.validate_listener(ls, true, msg)
          | let _: _PlanReject => check.fail("valid msg rejected")
          end
          _CoordApp.assert_reject(
            check,
            _RecoveryPlanner.validate_listener(ls, false, msg),
            "job mismatch")
          _CoordApp.assert_reject(
            check,
            _RecoveryPlanner.validate_listener(
              ls, true, _RecoverMsg(p.cluster_id, l_ep, p.action)),
            "stale epoch")
          _CoordApp.assert_reject(
            check,
            _RecoveryPlanner.validate_listener(
              ls, true, _RecoverMsg(p.cluster_id, l_ep - 1, p.action)),
            "stale epoch")
          _CoordApp.assert_reject(
            check,
            _RecoveryPlanner.validate_listener(
              ls, true, _RecoverMsg(cid2, p.active_epoch, p.action)),
            "cluster mismatch")

          let wrong_variants: Array[_RecoveryAction] =
            match kind
            | 0 =>
              [ _ActionDiscardPreparedAndFresh
                _ActionRestoreCurrent(1, pos1, c1_ep, pd)
                _ActionDiscardPreparedAndRestoreCurrent(1, pos1, c1_ep, pd)
                _ActionRollForwardPrepared(1, pos1, c1_ep, pd) ]
            | 1 =>
              [ _ActionFresh
                _ActionRestoreCurrent(1, pos1, c2_ep, pd)
                _ActionDiscardPreparedAndRestoreCurrent(1, pos1, c2_ep, pd) ]
            | 2 =>
              [ _ActionFresh
                _ActionDiscardPreparedAndFresh
                _ActionDiscardPreparedAndRestoreCurrent(cp1, pos1, c1_ep, pd)
                _ActionRollForwardPrepared(cp1, pos1, c1_ep, pd) ]
            | 3 =>
              [ _ActionFresh
                _ActionDiscardPreparedAndFresh
                _ActionRestoreCurrent(cp1, pos1, c1_ep, pd) ]
            | 4 =>
              [ _ActionFresh
                _ActionRestoreCurrent(1, pos1, c2_ep, pd)
                _ActionDiscardPreparedAndRestoreCurrent(1, pos1, c2_ep, pd) ]
            else
              [ _ActionFresh
                _ActionDiscardPreparedAndFresh
                _ActionRestoreCurrent(cp1, pos1, c1_ep, pd) ]
            end
          for wv in wrong_variants.values() do
            _CoordApp.assert_reject(
              check,
              _RecoveryPlanner.validate_listener(
                ls, true, _RecoverMsg(p.cluster_id, p.active_epoch, wv)),
              "inconsistent state")
          end

          match p.action
          | let a: _ActionRestoreCurrent =>
            let bads =
              [ _ActionRestoreCurrent(
                  a.cp_id + 1, a.position, a.commit_epoch, pd)
                _ActionRestoreCurrent(
                  a.cp_id, a.position + 1, a.commit_epoch, pd)
                _ActionRestoreCurrent(
                  a.cp_id, a.position, a.commit_epoch + 1, pd)
                _ActionRestoreCurrent(
                  a.cp_id, a.position, a.commit_epoch, short_d) ]
            for bad in bads.values() do
              _CoordApp.assert_reject(
                check,
                _RecoveryPlanner.validate_listener(
                  ls, true, _RecoverMsg(p.cluster_id, p.active_epoch, bad)),
                "inconsistent state")
            end
          | let a: _ActionDiscardPreparedAndRestoreCurrent =>
            let bads =
              [ _ActionDiscardPreparedAndRestoreCurrent(
                  a.cp_id + 1, a.position, a.commit_epoch, pd)
                _ActionDiscardPreparedAndRestoreCurrent(
                  a.cp_id, a.position + 1, a.commit_epoch, pd)
                _ActionDiscardPreparedAndRestoreCurrent(
                  a.cp_id, a.position, a.commit_epoch + 1, pd)
                _ActionDiscardPreparedAndRestoreCurrent(
                  a.cp_id, a.position, a.commit_epoch, short_d) ]
            for bad in bads.values() do
              _CoordApp.assert_reject(
                check,
                _RecoveryPlanner.validate_listener(
                  ls, true, _RecoverMsg(p.cluster_id, p.active_epoch, bad)),
                "inconsistent state")
            end
          | let a: _ActionRollForwardPrepared =>
            let bads =
              [ _ActionRollForwardPrepared(
                  a.cp_id + 1, a.position, a.commit_epoch, pd)
                _ActionRollForwardPrepared(
                  a.cp_id, a.position + 1, a.commit_epoch, pd)
                _ActionRollForwardPrepared(
                  a.cp_id, a.position, a.commit_epoch + 1, pd)
                _ActionRollForwardPrepared(
                  a.cp_id, a.position, a.commit_epoch, short_d) ]
            for bad in bads.values() do
              _CoordApp.assert_reject(
                check,
                _RecoveryPlanner.validate_listener(
                  ls, true, _RecoverMsg(p.cluster_id, p.active_epoch, bad)),
                "inconsistent state")
            end
          end
        | let rej: _PlanReject =>
          check.fail("valid scenario rejected: " + rej.reason)
        end
      })?
