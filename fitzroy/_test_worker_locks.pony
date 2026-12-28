use files = "files"
use pt = "pony_test"

class \nodoc\ iso _TestWorkerLocks is pt.UnitTest
  fun name(): String => "ledger/worker/locks"

  fun apply(h: pt.TestHelper) ? =>
    let f = _TestWorkerFixture
    let job = f.spec()?
    let d = _ReceiverFixture.root(h)?
    let store = _CommittedStorage
    let init = _WorkerProbe(h, d)
    h.assert_array_eq[U8](f.id(), store.init(d, job, f.gen(), init) as _Bytes)
    h.assert_true(init.handoff.both_locked)
    h.assert_array_eq[String](
      ["created-lock"; "generate"; "init-publish"; "confirm"], init.probes)
    let lock = f.file(d, "output.lock")?
    let inode = files.FileInfo(lock)?.inode
    for path in [f.file(d)?; lock].values() do
      h.assert_eq[U32](0x180, files.FileInfo(path)?.mode.u32())
    end
    _WorkerLocks(h, d, false, false)?
    let check = _WorkerProbe(h, d)
    let w = _TestReserve(d, job, f.id(), check)? as _ReservedWorker
    try
      h.assert_true(check.handoff.both_locked)
      h.assert_array_eq[String](["read"; "reserve-publish"], check.probes)
      _WorkerLocks(h, d, false, true)?
      let trace = _LedgerTrace("list")
      h.assert_true(_TestReserve(d, job, f.id(), trace)? is _StoreLocked)
      h.assert_true(store.init(d, job, f.gen(), trace) is _StoreLocked)
      h.assert_false(trace.hit)
    else error
    then w.dispose()
    end
    let next = _TestReserve(d, job, f.id())? as _ReservedWorker
    w.dispose()
    h.assert_true(_TestReserve(d, job, f.id())? is _StoreLocked)
    next.dispose()
    h.assert_eq[U64](inode, files.FileInfo(lock)?.inode)
    h.assert_eq[U32](0x180, files.FileInfo(f.file(d)?)?.mode.u32())
    _WorkerLocks(h, d, false, false)?

primitive \nodoc\ _WorkerLocks
  fun apply(
    h: pt.TestHelper,
    d: files.FilePath,
    directory: Bool,
    held: Bool,
    lock_name: String = "output.lock")
    ?
  =>
    let raw = _StorageUtil.open_dir_fd(d) as _OwnedFD
    let dir_lock = _FileLocks.exclusive(raw.fd())
    raw.dispose()
    _expect(h, dir_lock, directory)
    let path = _TestWorkerFixture.file(d, lock_name)?
    let file = _OpenTestFD(path, true) as _OwnedFD
    let lock = _FileLocks.exclusive(file.fd())
    file.dispose()
    _expect(h, lock, held)

  fun _expect(h: pt.TestHelper, result: (_StoreLocked | None | String), b: Bool)
  =>
    if b then h.assert_true(result is _StoreLocked)
    else h.assert_true(result is None)
    end

class \nodoc\ _WorkerProbe is _LedgerOps
  let _h: pt.TestHelper
  let _dir: files.FilePath
  embed handoff: _HandoffProbe
  embed probes: Array[String] = Array[String]

  new create(h: pt.TestHelper, d: files.FilePath) =>
    _h = h
    _dir = d
    handoff = _HandoffProbe(d, "output.lock")

  fun ref fail_unlock(): Bool => handoff.fail_unlock()

  fun ref fail(point: String): Bool =>
    if point == "read" then _check(point) end
    false

  fun ref after(point: String) =>
    match point
    | "created-lock" | "generate" | "init-publish" | "confirm"
    | "reserve-publish" => _check(point)
    end

  fun ref _check(point: String) =>
    let creating = point == "created-lock"
    try _WorkerLocks(_h, _dir, creating, not creating)?
    else _h.fail("lock probe failed at " + point)
    end
    probes.push(point)
