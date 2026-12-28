use files = "files"
use pt = "pony_test"

class \nodoc\ iso _TestPairFaults is pt.UnitTest
  fun name(): String => "committed/coord/store/faults"

  fun apply(h: pt.TestHelper) ? =>
    let f = _TestWorkerFixture
    for role in [_CoordConnectorRole; _CoordListenerRole].values() do
      let p = _TestPairFiles(role)?
      let root = _ReceiverFixture.root(h)?
      let data = p.bytes(f.id())?
      let trace = _LedgerTrace
      let fresh = _SubDir(h, root, "success")?
      p.init(fresh, f.id(), trace) as _Bytes
      let calls = Array[String]
      calls.append(["marker"; "created-lock"; "lock"; "unlock"])
      if role is _CoordConnectorRole then calls.push("generate") end
      calls.append(
        [ "init-create"; "init-write"; "init-sync"; "init-close"
          "init-rename"; "init-publish"; "remove"; "confirm" ])
      h.assert_array_eq[String](calls, trace.calls)
      for point in
        [ "list"; "entry"; "list-close"; "marker"; "marker-close"
          "create-lock"; "lock"; "unlock"; "init-clean"; "init-create"
          "init-write"; "init-flush"; "init-sync"; "init-close"; "init-rename"
          "init-publish"; "remove"; "confirm" ].values()
      do
        let d = _SubDir(h, root, point)?
        _fail(h, p, d, point)?
        let published =
          (point == "init-publish") or (point == "remove") or
            (point == "confirm")
        h.assert_eq[Bool](published, f.file(d, "pair.epoch")?.exists(), point)
        let id = if published then f.id() else f.other() end
        h.assert_array_eq[U8](id, p.init(d, id) as _Bytes)
        p.verify(d, p.bytes(id)?)?
      end
      for mask in [as USize: 10; 11].values() do
        let d = _SubDir(h, root, mask.string())?
        p.seed(d, data, mask)?
        for point in
          ["entry"; "open"; "read"; "eof"; "read-close"; "publish"].values()
        do
          _fail(h, p, d, point, if point == "entry" then 1 else 0 end)?
          p.verify(d, data, mask)?
        end
        h.assert_array_eq[U8](f.id(), p.init(d, f.id()) as _Bytes)
        p.verify(d, data)?
      end
    end

  fun _fail(
    h: pt.TestHelper,
    p: _TestPairFiles,
    d: files.FilePath,
    point: String,
    skip: USize = 0)
    ?
  =>
    let trace = _LedgerTrace(point, skip)
    p.init(d, _TestWorkerFixture.id(), trace) as String
    h.assert_true(trace.hit, point)
    h.assert_eq[String]("fail", trace.calls(trace.calls.size() - 1)?, point)
    if _TestWorkerFixture.file(d, "pair.lock")?.exists() then
      _WorkerLocks(h, d, false, false, "pair.lock")?
    end
