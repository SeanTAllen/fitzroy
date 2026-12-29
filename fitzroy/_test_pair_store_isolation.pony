use files = "files"
use pt = "pony_test"

class \nodoc\ iso _TestPairStoreIsolation is pt.UnitTest
  fun name(): String => "committed/coord/store/isolation"

  fun apply(h: pt.TestHelper) ? =>
    let f = _TestWorkerFixture
    let job = f.spec()?
    let spec = _CoordInspect.spec(3, false)?
    let r = _ReceiverFixture
    let root = r.root(h)?
    let receiver = _SubDir(h, root, "receiver")?
    let id = _LedgerStorage.init(receiver, r.gen()) as _Bytes
    let local = _SubDir(h, root, "local")?
    _CommittedStorage.init(local, job, f.gen()) as _Bytes
    let extra = f.file(receiver, "input.txt")?
    _CoordApp.write_raw(extra, "keep")?
    for entry in
      [ "pair.connector.init"; "pair.listener.init"; "pair.lock"; "pair.tmp"
        "pair.epoch"; "pair.current"; "pair.pending"; "pair.prepared"
        "archive.id" ].values()
    do
      let raw = _SubDir(h, root, entry)?
      let path = f.file(raw, entry)?
      _CoordApp.write_raw(path, "keep")?
      let incompatible = "checkpoint / storage / incompatible checkpoint format"
      h.assert_eq[String](incompatible, _Storage.open(raw) as String)
      h.assert_eq[String](
        incompatible, _CoordinatedStorage.open(raw, spec) as String)
      h.assert_false(f.file(raw, "lock")?.exists())
      _LedgerStorage.init(raw, r.gen()) as String
      h.assert_false(f.file(raw, "receiver.init")?.exists())
      h.assert_false(f.file(raw, "receiver.lock")?.exists())
      h.assert_false(f.file(raw, "receiver")?.exists())
      h.assert_array_eq[U8]("keep".array(), _ReadAllBytes(path)?)
      _CommittedStorage.init(raw, job) as String
      h.assert_false(f.file(raw, "output.init")?.exists())
      h.assert_false(f.file(raw, "output.lock")?.exists())
      h.assert_array_eq[U8]("keep".array(), _ReadAllBytes(path)?)
      let foreign = f.file(local, entry)?
      _CoordApp.write_raw(foreign, "keep")?
      f.reject(_TestReserve(local, job, f.id())?)?
      h.assert_array_eq[U8]("keep".array(), _ReadAllBytes(foreign)?)
      h.assert_true(foreign.remove())
      _receiver(h, receiver, id, entry)?
    end
    f.check(h, local, f.bytes(job, f.id(), 0)?)?
    h.assert_array_eq[U8]("keep".array(), _ReadAllBytes(extra)?)
    h.assert_true(extra.remove())
    r.check(h, receiver, id)?
    for role in [_CoordConnectorRole; _CoordListenerRole].values() do
      let p = _TestPairFiles(role)?
      for mask in [as USize: 0; 7; 10; 11].values() do
        _mixed(h, p, mask)?
      end
    end

  fun _mixed(h: pt.TestHelper, p: _TestPairFiles, mask: USize) ? =>
    let f = _TestWorkerFixture
    let data = p.bytes(f.id())?
    let dir = _ReceiverFixture.root(h)?
    p.seed(dir, data, mask, data)?
    for foreign in
      [ "lock"; "current"; "pending"; "prepared"; "epoch"; "epoch.pending"
        "output.lock"; "output.init"; "output.epoch"; "output.tmp"
        "output.current"; "output.pending"; "receiver"; "receiver.lock"
        "receiver.init"; "receiver.tmp"; "extra"; "pair.current"
        "pair.pending"; "pair.prepared"
        "archive.id" ].values()
    do
      let path = f.file(dir, foreign)?
      _CoordApp.write_raw(path, "keep")?
      p.init(dir, f.id()) as String
      h.assert_array_eq[U8]("keep".array(), _ReadAllBytes(path)?)
      h.assert_true(path.remove())
      p.verify(dir, data, mask, data)?
    end

  fun _receiver(
    h: pt.TestHelper,
    d: files.FilePath,
    id: _Bytes,
    entry: String)
    ?
  =>
    _WriterFixture.drive(_OpenLedger(d, id))?.dispose()
    let snap = _LedgerSnapshot(d)
    _RestartOutput._pull(snap)? as _SnapshotHeader
    _RestartOutput._pull(snap)? as _SnapshotEnd
    let file = _TestWorkerFixture.file(d, entry)?
    _CoordApp.write_raw(file, "keep")?
    let reason = "receiver / storage / incompatible directory"
    h.assert_eq[String](reason, _LedgerStorage.load(d, id) as String)
    h.assert_eq[String](reason, _OpenLedger(d, id).step() as String)
    h.assert_eq[String](reason, _LedgerSnapshot(d).step() as String)
    h.assert_array_eq[U8]("keep".array(), _ReadAllBytes(file)?)
    h.assert_true(file.remove())
