use files = "files"
use pt = "pony_test"

class \nodoc\ iso _TestWorkerFaults is pt.UnitTest
  fun name(): String => "ledger/worker/faults"

  fun apply(h: pt.TestHelper) ? =>
    let root = _ReceiverFixture.root(h)?
    let f = _TestWorkerFixture
    let spec = f.spec()?
    let d = _SubDir(h, root, "success")?
    let init = _LedgerTrace
    let store = _CommittedStorage
    store.init(d, spec, f.gen(), init) as _Bytes
    h.assert_array_eq[String](
      [ "marker"; "created-lock"; "lock"; "unlock"; "generate"; "init-create"
        "init-write"; "init-sync"; "init-close"; "init-rename"; "init-publish"
        "remove"; "confirm" ],
      init.calls)
    let reserve = _LedgerTrace
    (_TestReserve(d, spec, f.id(), reserve)? as _ReservedWorker).dispose()
    h.assert_array_eq[String](
      [ "lock"; "unlock"; "recover-sync"; "reserve-create"; "reserve-write"
        "reserve-sync"; "reserve-close"; "reserve-rename"; "reserve-publish" ],
      reserve.calls)
    let data = f.bytes(spec, f.id(), 0)?
    let ok =
      _ReadWorkerEpoch.read(_OutputNames, _ReadImage(data, 1), _LedgerIO(None))
    h.assert_array_eq[U8](data, ok as _Bytes)
    for offset in [as USize: 0; 1; 93].values() do
      let input = _ReadImage(data, 1, offset)
      h.assert_eq[String](
        "checkpoint / storage / output epoch read failed",
        _ReadWorkerEpoch.read(_OutputNames, input, _LedgerIO(None)) as String)
    end
    _init(h, root, spec)?
    _again(h, root, spec)?
    _next(h, root, spec)?

  fun _stopped(h: pt.TestHelper, trace: _LedgerTrace, point: String) ? =>
    h.assert_true(trace.hit, point)
    h.assert_eq[String]("fail", trace.calls(trace.calls.size() - 1)?, point)

  fun _init(h: pt.TestHelper, root: files.FilePath, spec: _CommittedSpec) ? =>
    let f = _TestWorkerFixture
    let store = _CommittedStorage
    for point in
      [ "list"; "entry"; "list-close"; "marker"; "marker-close"; "create-lock"
        "lock"; "unlock"; "init-clean"; "init-create"; "init-write"
        "init-flush"; "init-sync"; "init-close"; "init-rename"; "init-publish"
        "remove"; "confirm" ].values()
    do
      let d = _SubDir(h, root, point)?
      let ops = _LedgerTrace(point)
      store.init(d, spec, f.gen(), ops) as String
      _stopped(h, ops, point)?
      if f.file(d, "output.lock")?.exists() then
        _WorkerLocks(h, d, false, false)?
      end
      let installed =
        (point == "init-publish") or (point == "remove") or (point == "confirm")
      h.assert_eq[Bool](installed, f.file(d)?.exists(), point)
      let gen = _FixedClusterGen(f.other())
      let want = if installed then f.id() else f.other() end
      h.assert_array_eq[U8](want, store.init(d, spec, gen) as _Bytes, point)
      f.check(h, d, f.bytes(spec, want, 0)?)?
    end
    let fresh = _SubDir(h, root, "invalid")?
    for gen in
      [ _FixedClusterGen(f.id(), true); _FixedClusterGen([])
        _FixedClusterGen(recover val Array[U8].init(0, 16) end) ].values()
    do
      store.init(fresh, spec, gen) as String
      _WorkerLocks(h, fresh, false, false)?
      f.check(h, fresh, [], 3)?
    end
    h.assert_array_eq[U8](f.id(), store.init(fresh, spec, f.gen()) as _Bytes)

  fun _again(h: pt.TestHelper, root: files.FilePath, spec: _CommittedSpec) ? =>
    let f = _TestWorkerFixture
    let zero = f.bytes(spec, f.id(), 0)?
    let gen = _FixedClusterGen(f.other(), true)
    for mask in [as USize: 10; 11].values() do
      let d = _SubDir(h, root, mask.string())?
      f.seed(d, zero, mask)?
      for point in
        ["entry"; "open"; "read"; "eof"; "read-close"; "publish"].values()
      do
        let ops = _LedgerTrace(point, if point == "entry" then 1 else 0 end)
        _CommittedStorage.init(d, spec, gen, ops) as String
        _stopped(h, ops, point)?
        _WorkerLocks(h, d, false, false)?
        f.check(h, d, zero, mask)?
      end
      let end' = _LedgerTrace("entry", if mask == 10 then 2 else 3 end)
      h.assert_eq[String](
        "checkpoint / storage / directory read failed",
        _CommittedStorage.init(d, spec, gen, end') as String)
      _stopped(h, end', "entry")?
      _WorkerLocks(h, d, false, false)?
      f.check(h, d, zero, mask)?
      h.assert_array_eq[U8](
        f.id(), _CommittedStorage.init(d, spec, gen) as _Bytes)
      f.check(h, d, zero)?
    end

  fun _next(h: pt.TestHelper, root: files.FilePath, spec: _CommittedSpec) ? =>
    let f = _TestWorkerFixture
    let start = f.bytes(spec, f.id(), 9)?
    let next = f.bytes(spec, f.id(), 10)?
    let extra = _SubDir(h, root, "last-entry")?
    f.seed(extra, start, 14)?
    let end' = _LedgerTrace("entry", 3)
    h.assert_eq[String](
      "checkpoint / storage / directory read failed",
      _TestReserve(extra, spec, f.id(), end')? as String)
    _stopped(h, end', "entry")?
    _WorkerLocks(h, extra, false, false)?
    f.check(h, extra, start, 14)?
    f.reserved(h, extra, spec, f.id(), 10)?
    for point in
      [ "lock"; "list"; "entry"; "list-close"; "unlock"; "open"; "read"; "eof"
        "read-close"; "recover-sync"; "reserve-clean"; "reserve-create"
        "reserve-write"; "reserve-flush"; "reserve-sync"; "reserve-close"
        "reserve-rename"; "reserve-publish" ].values()
    do
      let d = _SubDir(h, root, "fault-" + point)?
      f.seed(d, start, 14)?
      let ops = _LedgerTrace(point, if point == "entry" then 2 else 0 end)
      f.reject(_TestReserve(d, spec, f.id(), ops)?)?
      _stopped(h, ops, point)?
      _WorkerLocks(h, d, false, false)?
      match point
      | "reserve-publish" => f.check(h, d, next)?
      | "reserve-create" => f.check(h, d, start)?
      | "reserve-write" | "reserve-flush" => f.check(h, d, start, 14, [])?
      | "reserve-sync" | "reserve-close" | "reserve-rename" =>
        f.check(h, d, start, 14, next)?
      else f.check(h, d, start, 14)?
      end
      let want: U64 = if point == "reserve-publish" then 11 else 10 end
      f.reserved(h, d, spec, f.id(), want)?
    end
