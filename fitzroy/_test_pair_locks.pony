use files = "files"
use pt = "pony_test"

class \nodoc\ iso _TestPairLocks is pt.UnitTest
  fun name(): String => "committed/coord/store/locks"

  fun apply(h: pt.TestHelper) ? =>
    let f = _TestWorkerFixture
    for role in [_CoordConnectorRole; _CoordListenerRole].values() do
      let p = _TestPairFiles(role)?
      let d = _ReceiverFixture.root(h)?
      let fresh = _PairLockProbe(h, d)?
      h.assert_array_eq[U8](f.id(), p.init(d, f.id(), fresh) as _Bytes)
      h.assert_true(fresh.handoff.both_locked)
      h.assert_array_eq[String](
        ["created-lock"; "init-publish"; "confirm"], fresh.calls)
      _WorkerLocks(h, d, false, false, "pair.lock")?
      let lock = f.file(d, "pair.lock")?
      let before = files.FileInfo(lock)?.inode
      let retry = _PairLockProbe(h, d)?
      h.assert_array_eq[U8](f.id(), p.init(d, f.id(), retry) as _Bytes)
      h.assert_true(retry.handoff.both_locked)
      h.assert_array_eq[String](["read"; "publish"], retry.calls)
      _WorkerLocks(h, d, false, false, "pair.lock")?
      h.assert_eq[U64](before, files.FileInfo(lock)?.inode)
      for path in [lock; f.file(d, "pair.epoch")?].values() do
        h.assert_eq[U32](0x180, files.FileInfo(path)?.mode.u32())
      end
    end

class \nodoc\ _PairLockProbe is _LedgerOps
  let _h: pt.TestHelper
  let _d: files.FilePath
  let _left: _TestPairFiles
  let _right: _TestPairFiles
  embed handoff: _HandoffProbe
  embed calls: Array[String] = Array[String]

  new create(h: pt.TestHelper, d: files.FilePath) ? =>
    _h = h
    _d = d
    _left = _TestPairFiles(_CoordConnectorRole)?
    _right = _TestPairFiles(_CoordListenerRole)?
    handoff = _HandoffProbe(d, "pair.lock")

  fun ref fail_unlock(): Bool => handoff.fail_unlock()

  fun ref fail(point: String): Bool =>
    if point == "read" then _check(point) end
    false

  fun ref after(point: String) =>
    match point
    | "created-lock" | "init-publish" | "confirm" | "publish" => _check(point)
    end

  fun ref _check(point: String) =>
    let creating = point == "created-lock"
    try _WorkerLocks(_h, _d, creating, not creating, "pair.lock")?
    else _h.fail("lock probe failed at " + point)
    end
    for p in [_left; _right].values() do
      let trace = _LedgerTrace("list")
      _h.assert_true(
        p.init(_d, _TestWorkerFixture.id(), trace) is _StoreLocked, point)
      _h.assert_false(trace.hit)
    end
    calls.push(point)
