use files = "files"
use pt = "pony_test"

class \nodoc\ iso _TestWorkerReservation is pt.UnitTest
  fun name(): String => "ledger/worker/reservation"

  fun apply(h: pt.TestHelper) ? =>
    let f = _TestWorkerFixture
    let job = f.spec()?
    let store = _CommittedStorage
    let root = _ReceiverFixture.root(h)?
    let first = _SubDir(h, root, "first")?
    let second = _SubDir(h, root, "second")?
    let a = store.init(first, job, f.gen()) as _Bytes
    let b = store.init(second, job, _FixedClusterGen(f.other())) as _Bytes
    h.assert_array_eq[U8](f.id(), a)
    h.assert_array_eq[U8](f.other(), b)
    let old = f.bytes(job, b, 0)?
    let ahead = f.bytes(job, a, 15)?
    _CoordApp.write_raw(f.file(second, "output.tmp")?, ahead)?
    f.reject(store.reserve(second, job, a))?
    f.reject(store.reserve(second, job, b.trim(0, 15)))?
    f.check(h, second, old, 14, ahead)?
    f.reserved(h, second, job, b, 1)?
    f.reject(store.reserve(first, job, b))?
    f.check(h, first, f.bytes(job, a, 0)?)?
    let random = _SubDir(h, root, "default")?
    let id = store.init(random, job) as _Bytes
    h.assert_true(_ClusterIdBytes.valid(id))
    let another = _SubDir(h, root, "another")?
    let other = store.init(another, job) as _Bytes
    h.assert_false(_DigestBytes.equal(id, other))
    f.reject(store.reserve(random, job, other))?
    f.reject(store.reserve(another, job, id))?
    f.reserved(h, random, job, id, 1)?
    f.reserved(h, another, job, other, 1)?
    _last(h, root, job, "rename")?
    _last(h, root, job, "publish")?

  fun _last(
    h: pt.TestHelper,
    root: files.FilePath,
    spec: _CommittedSpec,
    point: String)
    ?
  =>
    let d = _SubDir(h, root, point)?
    let f = _TestWorkerFixture
    let max = U64.max_value()
    let initial = f.bytes(spec, f.id(), max - 1)?
    let final' = f.bytes(spec, f.id(), max)?
    f.seed(d, initial)?
    let fail = _LedgerTrace("reserve-" + point)
    let store = _CommittedStorage
    f.reject(store.reserve(d, spec, f.id(), fail))?
    h.assert_true(fail.hit)
    _WorkerLocks(h, d, false, false)?
    if point == "rename" then
      f.check(h, d, initial, 14, final')?
      f.reserved(h, d, spec, f.id(), max)?
    end
    // A failed directory sync can consume the last available session.
    f.check(h, d, final')?
    _CoordApp.write_raw(f.file(d, "output.tmp")?, "torn")?
    h.assert_eq[String](
      "checkpoint / storage / output epoch exhausted",
      store.reserve(d, spec, f.id()) as String)
    f.check(h, d, final', 14)?
    _WorkerLocks(h, d, false, false)?
