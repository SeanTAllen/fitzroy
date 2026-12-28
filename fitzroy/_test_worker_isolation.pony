use pt = "pony_test"

class \nodoc\ iso _TestWorkerIsolation is pt.UnitTest
  fun name(): String => "ledger/worker/isolation"

  fun apply(h: pt.TestHelper) ? =>
    let f = _TestWorkerFixture
    let r = _ReceiverFixture
    let job = f.spec()?
    let root = r.root(h)?
    for marker in
      [ "output.init"; "output.lock"; "output.tmp"; "output.epoch"
        "output.current"; "output.pending" ].values()
    do
      let d = _SubDir(h, root, marker)?
      let id = _LedgerStorage.init(d, r.gen()) as _Bytes
      let path = f.file(d, marker)?
      _CoordApp.write_raw(path, "keep")?
      let reason = "receiver / storage / incompatible directory"
      h.assert_eq[String](reason, _LedgerStorage.init(d, r.gen()) as String)
      h.assert_eq[String](reason, _LedgerStorage.load(d, id) as String)
      h.assert_eq[String](reason, _OpenLedger(d, id).step() as String)
      h.assert_eq[String](reason, _LedgerSnapshot(d).step() as String)
      h.assert_array_eq[U8]("keep".array(), _ReadAllBytes(path)?)
      h.assert_true(path.remove())
      r.check(h, d, id)?
    end
    let data = f.bytes(job, f.id(), 0)?
    for foreign in
      [ "lock"; "current"; "pending"; "epoch"; "epoch.pending"; "prepared"
        "receiver"; "receiver.init"; "receiver.tmp"; "receiver.lock"; "extra" ]
        .values()
    do
      let d = _SubDir(h, root, foreign)?
      let path = f.file(d, foreign)?
      _CoordApp.write_raw(path, "keep")?
      _CommittedStorage.init(d, job) as String
      h.assert_false(f.file(d, "output.lock")?.exists())
      h.assert_false(f.file(d, "output.init")?.exists())
      f.seed(d, data, 14)?
      f.reject(_TestReserve(d, job, f.id())?)?
      h.assert_array_eq[U8]("keep".array(), _ReadAllBytes(path)?)
      h.assert_true(path.remove())
      f.check(h, d, data, 14)?
    end
    let raw = _SubDir(h, root, "raw")?
    let input = f.file(raw, "input.txt")?
    _CoordApp.write_raw(input, "test")?
    (_Storage.open(raw) as _CheckpointStore).dispose()
    let paired = _CoordInspect.spec(3, false)?
    (_CoordinatedStorage.open(raw, paired) as _CoordinatedStore).dispose()
    h.assert_array_eq[U8]("test".array(), _ReadAllBytes(input)?)
    h.assert_true(input.remove())
    _CommittedStorage.init(raw, job) as String
    h.assert_false(f.file(raw, "output.init")?.exists())
