use buffered = "buffered"
use files = "files"
use m = "msgpack"
use pt = "pony_test"

class \nodoc\ iso _TestCommittedSpec is pt.UnitTest
  fun name(): String => "ledger/worker/description"

  fun apply(h: pt.TestHelper) ? =>
    let f = _TestWorkerFixture
    let root = _ReceiverFixture.root(h)?
    let actual = f.spec()?
    let id = _ReceiverFixture.id()
    let replay = actual.replay
    for desc in [as _SourceDesc: _PlainU32; _PlainFramed(4)].values() do
      let plain = _CheckpointSpec("Job", "1", "src", desc, [], _launch())?
      h.assert_error({()? => _CommittedSpec(plain, id, "schema")? })
    end
    _CoordApp.two_keyed()._checkpoint_spec("Job", "") as String
    h.assert_error({()? => _CommittedSpec(replay, id, "")? })
    let zero = _LedgerFixture.bytes(0, 16)
    h.assert_error({()? => _CommittedSpec(replay, zero, "x")? })
    h.assert_error({()? => _CommittedSpec(replay, id.trim(1), "x")? })
    _size(h, replay, id)?
    let bytes = _CoordApp.two_keyed("in\x00\xff")
    let spec = bytes._checkpoint_spec("name", "rev") as _CheckpointSpec
    let schema = "bin\xff\x00"
    let out: buffered.Writer = buffered.Writer
    m.MessagePackEncoder.array(out, 6)
    m.MessagePackEncoder.uint(out, 1)
    m.MessagePackEncoder.bin(out, "committed")?
    m.MessagePackEncoder.uint(out, 1)
    m.MessagePackEncoder.bin(out, spec.description)?
    m.MessagePackEncoder.bin(out, id)?
    m.MessagePackEncoder.bin(out, schema)?
    let stored = _CommittedSpec(spec, id, schema)?
    h.assert_array_eq[U8](_Join(out.done()), stored.description.array())
    _contracts(h, root, id)?
    let port = _CoordApp.two_keyed(where sink_port = 9002)
    _portable(h, root, "port", _CoordApp.two_keyed(), port)?
    _portable(
      h,
      root,
      "codec",
      _CoordApp.tagged_app(true),
      _CoordApp.tagged_app(false))?

  fun _size(h: pt.TestHelper, replay: _CheckpointSpec, id: _Bytes) ? =>
    let probe = String.from_array(_LedgerFixture.bytes(0, 65_536))
    let overhead =
      _CommittedSpec(replay, id, probe)?.description.size() - probe.size()
    let width = USize(1_048_576) - overhead
    let full = String.from_array(_LedgerFixture.bytes(42, width))
    let exact = _CommittedSpec(replay, id, full)?
    h.assert_eq[USize](1_048_576, exact.description.size())
    h.assert_error({()? => _CommittedSpec(replay, id, full + "x")? })

  fun _portable(
    h: pt.TestHelper,
    root: files.FilePath,
    case_name: String,
    first: Application[Replayable],
    second: Application[Replayable])
    ?
  =>
    let f = _TestWorkerFixture
    let d = _SubDir(h, root, case_name)?
    let a = first._checkpoint_spec("Worker", "r1") as _CheckpointSpec
    let b = second._checkpoint_spec("Worker", "r1") as _CheckpointSpec
    let id = _ReceiverFixture.id()
    let job = _CommittedSpec(a, id, "binary")?
    let next = _CommittedSpec(b, id, "binary")?
    let lineage = _CommittedStorage.init(d, job, f.gen()) as _Bytes
    f.reserved(h, d, next, lineage, 1)?

  fun _contracts(h: pt.TestHelper, root: files.FilePath, id: _Bytes) ? =>
    let f = _TestWorkerFixture
    let base = _variant("base", id)?
    let data = f.bytes(base, f.id(), 0)?
    for mask in [as USize: 10; 11; 14].values() do
      let d = _SubDir(h, root, mask.string())?
      f.seed(d, data, mask)?
      for field in
        [ "job"; "revision"; "source"; "stream"; "order"; "stage"; "keys"
          "outputs"; "state"; "receiver"; "schema" ].values()
      do
        let other = _variant(field, id)?
        if mask == 14 then
          f.reject(_CommittedStorage.reserve(d, other, f.id()))?
        else _CommittedStorage.init(d, other, f.gen()) as String
        end
        f.check(h, d, data, mask)?
      end
    end

  fun _variant(field: String, id: _Bytes): _CommittedSpec ? =>
    let job = if field == "job" then "j2" else "j" end
    let revision = if field == "revision" then "r2" else "r" end
    let src = if field == "source" then "s2" else "s" end
    let stream = if field == "stream" then "i2" else "i" end
    let stage = if field == "stage" then "t2" else "t" end
    let keys: USize = if field == "keys" then 11 else 10 end
    let outputs: USize = if field == "outputs" then 5 else 4 end
    let state = if field == "state" then "k2" else "k" end
    let receiver =
      if field == "receiver" then _ReceiverFixture.other() else id end
    let schema = if field == "schema" then "o2" else "o" end
    let stages: Array[_CheckpointStage] val =
      if field == "order" then
        [_KeyedStage(1, "K", keys, state); _StatelessStage(2, stage, outputs)]
      else
        [_StatelessStage(1, stage, outputs); _KeyedStage(2, "K", keys, state)]
      end
    let replay =
      _CheckpointSpec(
        job,
        revision,
        src,
        _ReplaySourceDesc(stream),
        stages,
        _launch())?
    _CommittedSpec(replay, receiver, schema)?

  fun _launch(): _Launch =>
    let sink = TCPSinkConfig[String](_Text, "::1", 1)
    _Direct[String]("Test", _Words(), sink)
