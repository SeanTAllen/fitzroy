use files = "files"
use pt = "pony_test"

primitive \nodoc\ _ReceiverFixture
  fun id(): _Bytes => "receiver-1234567".array()
  fun other(): _Bytes => "receiver-7654321".array()
  fun gen(): _FixedClusterGen => _FixedClusterGen(id())

  fun root(h: pt.TestHelper): files.FilePath ? =>
    let auth = files.FileAuth(h.env.root)
    let dir = files.FilePath.mkdtemp(auth, "/tmp/fitz-ledger-")?
    h.dispose_when_done(_RemoveDir(dir))
    dir

  fun path(d: files.FilePath, file: String): files.FilePath ? =>
    files.FilePath.from(d, file, d.caps)?

  fun check(h: pt.TestHelper, d: files.FilePath, expected: _Bytes) ? =>
    let store = _LedgerStorage.load(d, expected) as _LockedLedger
    store.dispose()
    let fresh = store.manifest as _UnboundLedger
    h.assert_array_eq[U8](expected, fresh.receiver)
    let entries = files.Directory(d)?
    try
      h.assert_eq[USize](2, entries.entries()?.size())
    else error
    then
      entries.dispose()
    end
    for name in ["receiver"; "receiver.lock"].values() do
      let info = files.FileInfo(path(d, name)?)?
      h.assert_true(info.file and (not info.symlink))
      h.assert_eq[U32](0x180, info.mode.u32())
    end

  fun reject(h: pt.TestHelper, result: (_LockedLedger | _StoreLocked | String))
  =>
    match \exhaustive\ result
    | let loaded: _LockedLedger =>
      loaded.dispose()
      h.fail("unexpected load")
    | _StoreLocked => h.fail("unexpected lock contention")
    | let _: String => None
    end

class \nodoc\ _LedgerTrace is _LedgerOps
  let _point: String
  var _skip: USize
  var hit: Bool = false
  var generated: USize = 0
  var entries: USize = 0
  embed calls: Array[String] = Array[String]

  new create(point: String = "", skip: USize = 0) =>
    _point = point
    _skip = skip

  fun ref fail_unlock(): Bool =>
    calls.push("unlock")
    fail("unlock")

  fun ref fail(point: String): Bool =>
    if point == "entry" then entries = entries + 1 end
    if point != _point then return false end
    if _skip > 0 then
      _skip = _skip - 1
      return false
    end
    hit = true
    calls.push("fail")
    true

  fun ref after(point: String) =>
    if point == "generate" then generated = generated + 1 end
    calls.push(point)

class \nodoc\ iso _TestLedgerIdentity is pt.UnitTest
  fun name(): String => "ledger/storage/identity"

  fun apply(h: pt.TestHelper) ? =>
    let f = _ReceiverFixture
    let root = f.root(h)?
    let d = _SubDir(h, root, "fresh")?
    let init = _LedgerTrace
    let id = _LedgerStorage.init(d, f.gen(), init) as _Bytes
    h.assert_array_eq[U8](f.id(), id)
    h.assert_array_eq[String](
      [ "marker"; "lock"; "unlock"; "generate"; "create"; "write"
        "sync"; "close"; "rename"; "publish"; "remove"; "confirm" ],
      init.calls)
    let path = f.path(d, "receiver")?
    let info = files.FileInfo(path)?
    let fail = _FixedClusterGen(f.other(), true)
    for gen in [fail; _FixedClusterGen(f.other())].values() do
      let retry = _LedgerTrace
      h.assert_array_eq[U8](id, _LedgerStorage.init(d, gen, retry) as _Bytes)
      h.assert_eq[USize](0, retry.generated)
      h.assert_true(_StorageUtil.same_inode(info, files.FileInfo(path)?))
      h.assert_array_eq[U8](_ManifestFixture.fresh(), _ReadAllBytes(path)?)
      f.check(h, d, id)?
    end
    for gen in
      [ fail
        _FixedClusterGen(_LedgerFixture.bytes(0, 16))
        _FixedClusterGen(_LedgerFixture.bytes(1, 15))
        _FixedClusterGen(_LedgerFixture.bytes(1, 17)) ].values()
    do
      let invalid = f.root(h)?
      _LedgerStorage.init(invalid, gen) as String
      h.assert_false(f.path(invalid, "receiver")?.exists())
      let valid = _Join([_LedgerFixture.bytes(0, 15); "x"])
      let fixed = _FixedClusterGen(valid)
      let actual = _LedgerStorage.init(invalid, fixed) as _Bytes
      h.assert_array_eq[U8](valid, actual)
      f.check(h, invalid, valid)?
    end
    let random = _SubDir(h, root, "random")?
    let generated = _LedgerStorage.init(random) as _Bytes
    h.assert_true(_ClusterIdBytes.valid(generated))
    f.check(h, random, generated)?

class \nodoc\ iso _TestLedgerInventory is pt.UnitTest
  fun name(): String => "ledger/storage/inventory"

  fun apply(h: pt.TestHelper) ? =>
    let f = _ReceiverFixture
    let root = f.root(h)?
    let names = ["receiver.init"; "receiver.lock"; "receiver.tmp"; "receiver"]
    var mask: USize = 0
    while mask < 16 do
      let d = _SubDir(h, root, mask.string())?
      for (i, file) in names.pairs() do
        if (mask and (USize(1) << i)) != 0 then
          let data: _Bytes = if i == 3 then _ManifestFixture.fresh() else [] end
          _CoordApp.write_raw(f.path(d, file)?, data)?
        end
      end
      let loaded = _LedgerStorage.load(d, f.id())
      match mask
      | 10 | 14 => (loaded as _LockedLedger).dispose()
      else f.reject(h, loaded)
      end
      _unchanged(h, d, names, mask)?
      let extra = f.path(d, ".extra")?
      _CoordApp.write_raw(extra, "keep")?
      _LedgerStorage.init(d, f.gen()) as String
      _unchanged(h, d, names, mask)?
      h.assert_array_eq[U8]("keep".array(), _ReadAllBytes(extra)?)
      h.assert_true(extra.remove())
      let trace = _LedgerTrace
      let result = _LedgerStorage.init(d, _FixedClusterGen(f.other()), trace)
      match mask
      | 0 | 1 | 3 | 7 =>
        h.assert_array_eq[U8](f.other(), result as _Bytes)
        h.assert_eq[USize](1, trace.generated)
        f.check(h, d, f.other())?
      | 10 | 11 =>
        h.assert_array_eq[U8](f.id(), result as _Bytes)
        h.assert_eq[USize](0, trace.generated)
        f.check(h, d, f.id())?
      else
        result as String
        h.assert_eq[USize](0, trace.generated)
        _unchanged(h, d, names, mask)?
      end
      mask = mask + 1
    end
    _remnants(h)?
    let many = _SubDir(h, root, "many")?
    for i in [as USize: 1; 2; 3; 4; 5; 6].values() do
      _CoordApp.write_raw(f.path(many, i.string())?, "x")?
    end
    let probe = _LedgerTrace
    _LedgerStorage.init(many, f.gen(), probe) as String
    h.assert_eq[USize](1, probe.entries)

  fun _unchanged(
    h: pt.TestHelper,
    d: files.FilePath,
    names: Array[String] box,
    mask: USize)
    ?
  =>
    let f = _ReceiverFixture
    for (i, file) in names.pairs() do
      let present = (mask and (USize(1) << i)) != 0
      let path = f.path(d, file)?
      h.assert_eq[Bool](present, path.exists())
      if present then
        let info = files.FileInfo(path)?
        h.assert_true(info.file and (not info.symlink))
        if i == 3 then
          h.assert_array_eq[U8](_ManifestFixture.fresh(), _ReadAllBytes(path)?)
        else
          h.assert_eq[USize](0, info.size)
        end
      end
    end

  fun _remnants(h: pt.TestHelper) ? =>
    let f = _ReceiverFixture
    let fresh = _ManifestFixture.fresh()
    for file in ["receiver.init"; "receiver.lock"; "receiver.tmp"].values() do
      let d = f.root(h)?
      let marker = f.path(d, "receiver.init")?
      let lock = f.path(d, "receiver.lock")?
      let path = f.path(d, file)?
      if file != "receiver.init" then _CoordApp.write_raw(marker, "")? end
      if file == "receiver.tmp" then _CoordApp.write_raw(lock, "")? end
      let bytes =
        if file == "receiver.tmp" then _Join([fresh; "!"])
        else fresh
        end
      _CoordApp.write_raw(path, bytes)?
      let trace = _LedgerTrace
      let rejected = _LedgerStorage.init(d, f.gen(), trace)
      h.assert_eq[String](
        "receiver / storage / incompatible directory", rejected as String)
      h.assert_eq[USize](0, trace.generated)
      h.assert_true(path.exists(), file)
      h.assert_array_eq[U8](bytes, _ReadAllBytes(path)?)
      h.assert_true(marker.exists())
      h.assert_eq[Bool](file != "receiver.init", lock.exists())
      h.assert_false(f.path(d, "receiver")?.exists())
    end
    for size in [as USize: 1; 53; 54].values() do
      let d = f.root(h)?
      _CoordApp.write_raw(f.path(d, "receiver.init")?, "")?
      _CoordApp.write_raw(f.path(d, "receiver.lock")?, "")?
      _CoordApp.write_raw(f.path(d, "receiver.tmp")?, fresh.trim(0, size))?
      let id = _LedgerStorage.init(d, _FixedClusterGen(f.other())) as _Bytes
      h.assert_array_eq[U8](f.other(), id)
      f.check(h, d, id)?
    end
    let valid = f.root(h)?
    _LedgerStorage.init(valid, f.gen()) as _Bytes
    let bad = f.path(valid, "receiver.lock")?
    _WriteAllBytes(bad, fresh)?
    f.reject(h, _LedgerStorage.load(valid, f.id()))
    _LedgerStorage.init(valid, f.gen()) as String
    h.assert_array_eq[U8](fresh, _ReadAllBytes(bad)?)

class \nodoc\ iso _TestLedgerReload is pt.UnitTest
  fun name(): String => "ledger/storage/reload"

  fun apply(h: pt.TestHelper) ? =>
    let f = _ReceiverFixture
    let d = f.root(h)?
    _LedgerStorage.init(d, f.gen()) as _Bytes
    f.reject(h, _LedgerStorage.load(d, f.other()))
    let path = f.path(d, "receiver")?
    let b = _SegmentFixture.binding()?
    let first = _LedgerFixture.first(b)
    let second = _LedgerFixture.second(b)
    _bound(h, d, b, None, None)?
    _bound(h, d, b, None, _LedgerPrepared(first))?
    _bound(h, d, b, None, _LedgerAborted(first))?
    _bound(h, d, b, first, None)?
    _bound(h, d, b, first, _LedgerPrepared(second))?
    _bound(h, d, b, first, _LedgerAborted(second))?
    let huge: String = "s".repeat_str(1_048_576)
    let full = _LedgerBinding(f.id(), b.lineage, huge, huge)?
    let next = _LedgerPrepared(_LedgerFixture.second(full))
    _bound(h, d, full, _LedgerFixture.first(full), next)?
    _limit(h, path)?
    f.reject(h, _LedgerStorage.load(d, f.id()))
    let fresh = _ManifestFixture.fresh()
    let broken = fresh.clone()
    broken(5)? = 1
    let future = fresh.clone()
    future(4)? = 2
    for bytes in
      [ as _Bytes: fresh.trim(0, 53); consume broken; consume future ].values()
    do
      _WriteAllBytes(path, bytes)?
      f.reject(h, _LedgerStorage.load(d, f.id()))
      _immutable(h, d, path, bytes)?
    end
    _WriteAllBytes(path, _ManifestFixture.pending())?
    let segment = f.path(d, "committed.1")?
    let tmp = f.path(d, "receiver.tmp")?
    _CoordApp.write_raw(segment, "keep")?
    let stale = _CheckManifest(h, b, 3, first, None)?
    _CoordApp.write_raw(tmp, stale)?
    let io = _LedgerTrace("list")
    let owner = _LedgerStorage.load(d, f.id(), io) as _LockedLedger
    owner.dispose()
    h.assert_false(io.hit)
    let read = owner.manifest as _LedgerState
    h.assert_eq[U64](0xf000_0000_0000_0001, read.fence)
    h.assert_eq[U64](3, (read.next as _LedgerPrepared).receipt.cp_id)
    h.assert_array_eq[U8]("keep".array(), _ReadAllBytes(segment)?)
    h.assert_array_eq[U8](stale, _ReadAllBytes(tmp)?)

  fun _bound(
    h: pt.TestHelper,
    d: files.FilePath,
    b: _LedgerBinding,
    head: (_LedgerReceipt | None),
    next: _LedgerNext)
    ?
  =>
    let f = _ReceiverFixture
    let path = f.path(d, "receiver")?
    let bytes = _CheckManifest(h, b, 3, head, next)?
    _WriteAllBytes(path, bytes)?
    let loaded = _LedgerStorage.load(d, b.receiver) as _LockedLedger
    loaded.dispose()
    _CheckManifest.check(h, b, 3, head, next, loaded.manifest as _LedgerState)?
    f.reject(h, _LedgerStorage.load(d, f.other()))
    _immutable(h, d, path, bytes)?

  fun _immutable(
    h: pt.TestHelper,
    d: files.FilePath,
    path: files.FilePath,
    bytes: _Bytes)
    ?
  =>
    let f = _ReceiverFixture
    let marker = f.path(d, "receiver.init")?
    for marked in [false; true].values() do
      if marked then _CoordApp.write_raw(marker, "")? end
      let trace = _LedgerTrace
      _LedgerStorage.init(d, f.gen(), trace) as String
      h.assert_eq[USize](0, trace.generated)
      h.assert_array_eq[U8](bytes, _ReadAllBytes(path)?)
      if marked then h.assert_true(marker.remove()) end
    end

  fun _limit(h: pt.TestHelper, path: files.FilePath) ? =>
    let full = _ReadAllBytes(path)?
    h.assert_eq[USize](2_097_448, full.size())
    _WriteAllBytes(path, _Join([full; "!x"]))?
    let fd = _OpenTestFD(path, false) as _OwnedFD
    try
      let result = _LedgerManifestIO._read_fd(fd, _LedgerIO(None))
      h.assert_eq[String](
        "receiver / storage / invalid manifest", result as String)
      // Only the first byte beyond the maximum should have been consumed.
      let input = _FileImageInput(fd, 1)
      let sentinel: _Bytes = input.read(1)
      h.assert_array_eq[U8]("x".array(), sentinel)
    else error
    then
      fd.dispose()
    end
    _WriteAllBytes(path, _Join([full; "!"]))?

class \nodoc\ iso _TestLedgerIsolation is pt.UnitTest
  fun name(): String => "ledger/storage/isolation"

  fun apply(h: pt.TestHelper) ? =>
    let f = _ReceiverFixture
    let spec = _CoordInspect.spec(3, false)?
    let root = f.root(h)?
    let err = "checkpoint / storage / incompatible checkpoint format"
    let missing = f.path(root, "missing")?
    h.assert_eq[String](
      "receiver / storage / directory reservation failed",
      _LedgerStorage.init(missing, f.gen()) as String)
    for file in
      [ "receiver"; "receiver.lock"; "receiver.tmp"; "receiver.init"
        "output.init"; "output.lock"; "output.tmp"; "output.epoch"
        "output.current"; "output.pending" ].values()
    do
      let d = _SubDir(h, root, file)?
      let lock = f.path(d, "lock")?
      let pending = f.path(d, "pending")?
      let epoch = f.path(d, "epoch.pending")?
      _CoordApp.write_raw(f.path(d, file)?, "receiver")?
      if (file == "output.current") or (file == "output.pending") then
        _AssertStorageOpenErr(h, d, err)
        h.assert_eq[String](err, _CoordinatedStorage.open(d, spec) as String)
        _LedgerStorage.init(d, f.gen()) as String
        _CommittedStorage.init(d, _TestWorkerFixture.spec()?) as String
        let dir = files.Directory(d)?
        h.assert_eq[USize](1, dir.entries()?.size())
        dir.dispose()
        let kept = _ReadAllBytes(f.path(d, file)?)?
        h.assert_array_eq[U8]("receiver".array(), kept)
      end
      _CoordApp.write_raw(pending, "keep")?
      _AssertStorageOpenErr(h, d, err)
      h.assert_false(lock.exists())
      _CoordApp.write_raw(epoch, "epoch")?
      h.assert_eq[String](err, _CoordinatedStorage.open(d, spec) as String)
      h.assert_false(lock.exists())
      let other = files.CreateFile(lock) as files.File
      h.assert_true(other.chmod(files.FileMode))
      other.dispose()
      let mode = files.FileInfo(lock)?.mode.u32()
      h.assert_ne[U32](0x180, mode)
      h.assert_eq[String](err, _CoordinatedStorage.open(d, spec) as String)
      h.assert_eq[U32](mode, files.FileInfo(lock)?.mode.u32())
      h.assert_array_eq[U8]("epoch".array(), _ReadAllBytes(epoch)?)
      h.assert_true(epoch.remove())
      _AssertStorageOpenErr(h, d, err)
      h.assert_eq[U32](mode, files.FileInfo(lock)?.mode.u32())
      h.assert_array_eq[U8]("keep".array(), _ReadAllBytes(pending)?)

      let reserved = f.path(d, file)?
      h.assert_true(reserved.remove())
      h.assert_true(reserved.mkdir())
      h.assert_true(lock.remove())
      _AssertStorageOpenErr(h, d, err)
      _CoordApp.write_raw(epoch, "epoch")?
      h.assert_eq[String](err, _CoordinatedStorage.open(d, spec) as String)
      h.assert_false(lock.exists())
      h.assert_true(files.FileInfo(reserved)?.directory)
      h.assert_array_eq[U8]("epoch".array(), _ReadAllBytes(epoch)?)
      h.assert_array_eq[U8]("keep".array(), _ReadAllBytes(pending)?)

      let bad = f.root(h)?
      _LedgerStorage.init(bad, f.gen()) as _Bytes
      let path = f.path(bad, file)?
      if path.exists() then h.assert_true(path.remove()) end
      h.assert_true(path.mkdir())
      let failure = _LedgerStorage.load(bad, f.id()) as String
      if file == "receiver" then
        h.assert_eq[String](
          "receiver / storage / manifest open failed", failure)
      end
      _LedgerStorage.init(bad, f.gen()) as String
      h.assert_true(files.FileInfo(path)?.directory)
    end
    for file in
      ["lock"; "pending"; "current"; "prepared"; "epoch"; "epoch.pending"]
        .values()
    do
      let d = _SubDir(h, root, file)?
      _LedgerStorage.init(d, f.gen()) as _Bytes
      let path = f.path(d, file)?
      _CoordApp.write_raw(path, "worker")?
      f.reject(h, _LedgerStorage.load(d, f.id()))
      _LedgerStorage.init(d, f.gen()) as String
      h.assert_array_eq[U8]("worker".array(), _ReadAllBytes(path)?)
    end

class \nodoc\ _HandoffProbe is _LedgerOps
  let _dir: files.FilePath
  let _name: String
  var both_locked: Bool = false

  new create(dir: files.FilePath, name: String) =>
    _dir = dir
    _name = name

  fun ref fail(point: String): Bool => false
  fun ref after(point: String) => None

  fun ref fail_unlock(): Bool =>
    try
      let d = _StorageUtil.open_dir_fd(_dir) as _OwnedFD
      let reserved = _FileLocks.exclusive(d.fd()) is _StoreLocked
      d.dispose()
      let path = _ReceiverFixture.path(_dir, _name)?
      let file = _OpenTestFD(path, true) as _OwnedFD
      both_locked =
        reserved and (_FileLocks.exclusive(file.fd()) is _StoreLocked)
      file.dispose()
    end
    false

class \nodoc\ iso _TestLedgerLocks is pt.UnitTest
  fun name(): String => "ledger/storage/locks-and-caps"

  fun apply(h: pt.TestHelper) ? =>
    let f = _ReceiverFixture
    let d = f.root(h)?
    let spec = _CoordInspect.spec(3, false)?
    let fd = _StorageUtil.open_dir_fd(d) as _OwnedFD
    h.assert_true(_FileLocks.exclusive(fd.fd()) is None)
    h.assert_true(_Storage.open(d) is _StoreLocked)
    h.assert_true(_CoordinatedStorage.open(d, spec) is _StoreLocked)
    h.assert_true(_LedgerStorage.init(d, f.gen()) is _StoreLocked)
    h.assert_true(_LedgerStorage.load(d, f.id()) is _StoreLocked)
    fd.dispose()
    let entries = files.Directory(d)?
    h.assert_eq[USize](0, entries.entries()?.size())
    entries.dispose()
    let probe = _HandoffProbe(d, "receiver.lock")
    _LedgerStorage.init(d, f.gen(), probe) as _Bytes
    h.assert_true(probe.both_locked)
    probe.both_locked = false
    let store = _LedgerStorage.load(d, f.id(), probe) as _LockedLedger
    h.assert_true(probe.both_locked)
    _available(h, d)?
    let contender = _LedgerTrace("list")
    h.assert_true(_LedgerStorage.init(d, f.gen(), contender) is _StoreLocked)
    h.assert_false(contender.hit)
    h.assert_true(_LedgerStorage.load(d, f.id()) is _StoreLocked)
    store.dispose()
    let again = _LedgerStorage.load(d, f.id()) as _LockedLedger
    store.dispose()
    h.assert_true(_LedgerStorage.load(d, f.id()) is _StoreLocked)
    again.dispose()
    let worker = f.root(h)?
    let unlock = _LedgerTrace("unlock")
    _StorageUtil.open_dir_validated(worker, unlock) as String
    h.assert_true(unlock.hit)
    let check = _HandoffProbe(worker, "lock")
    match _StorageUtil.open_dir_validated(worker, check)
    | (let dir: files.Directory, let raw: _OwnedFD, let lock: _OwnedFD) =>
      h.assert_true(check.both_locked)
      _available(h, worker)?
      lock.dispose()
      dir.dispose()
      raw.dispose()
    else error
    end
    _caps(h, d, worker, spec)?

  fun _available(h: pt.TestHelper, d: files.FilePath) ? =>
    let probe = _StorageUtil.open_dir_fd(d) as _OwnedFD
    h.assert_true(_FileLocks.exclusive(probe.fd()) is None)
    probe.dispose()

  fun _caps(
    h: pt.TestHelper,
    d: files.FilePath,
    worker: files.FilePath,
    spec: _CoordinatedSpec)
    ?
  =>
    let f = _ReceiverFixture
    let required: Array[_StorageCap] val =
      [ files.FileLookup; files.FileRead; files.FileWrite; files.FileCreate
        files.FileRemove; files.FileRename; files.FileStat; files.FileSync
        files.FileChmod ]
    let job = _TestWorkerFixture.spec()?
    let out = f.root(h)?
    let id = _CommittedStorage.init(out, job) as _Bytes
    for missing in required.values() do
      let caps = recover trn files.FileCaps end
      for cap in required.values() do
        if cap isnt missing then caps.set(cap) end
      end
      let subset: files.FileCaps val = consume caps
      let output = files.FilePath.from(out, ".", subset)?
      _CommittedStorage.init(output, job) as String
      _TestWorkerFixture.reject(_TestReserve(output, job, id)?)?
      let limited = files.FilePath.from(d, ".", subset)?
      f.reject(h, _LedgerStorage.load(limited, f.id()))
      _LedgerStorage.init(limited, f.gen()) as String
    end
    let exact = recover trn files.FileCaps end
    for cap in required.values() do exact.set(cap) end
    let all: files.FileCaps val = consume exact
    let permitted = files.FilePath.from(out, ".", all)?
    h.assert_array_eq[U8](id, _CommittedStorage.init(permitted, job) as _Bytes)
    _TestWorkerFixture.reserved(h, permitted, job, id, 1)?
    let path = files.FilePath.from(f.root(h)?, ".", all)?
    _LedgerStorage.init(path, f.gen()) as _Bytes
    (_LedgerStorage.load(path, f.id()) as _LockedLedger).dispose()
    let w = files.FilePath.from(worker, ".", all)?
    (_Storage.open(w) as _CheckpointStore).dispose()
    (_CoordinatedStorage.open(w, spec) as _CoordinatedStore).dispose()

class \nodoc\ iso _TestLedgerFaults is pt.UnitTest
  fun name(): String => "ledger/storage/faults"

  fun apply(h: pt.TestHelper) ? =>
    let f = _ReceiverFixture
    let root = f.root(h)?
    for point in
      [ "list"; "entry"; "list-close"; "marker"; "marker-close"
        "create-lock"; "lock"; "unlock"; "clean"; "create"; "write"; "flush"
        "sync"; "close"; "rename"; "publish"; "remove"; "confirm" ].values()
    do
      let d = _SubDir(h, root, point)?
      let ops = _LedgerTrace(point)
      _LedgerStorage.init(d, f.gen(), ops) as String
      h.assert_true(ops.hit, point)
      h.assert_eq[String]("fail", ops.calls(ops.calls.size() - 1)?, point)
      let published =
        (point == "publish") or (point == "remove") or (point == "confirm")
      let file = f.path(d, "receiver")?
      h.assert_eq[Bool](published, file.exists(), point)
      let retry = _FixedClusterGen(f.other())
      let expected = if published then f.id() else f.other() end
      h.assert_array_eq[U8](expected, _LedgerStorage.init(d, retry) as _Bytes)
      f.check(h, d, expected)?
    end
    _retry(h, root)?
    _read(h, root)?

  fun _retry(h: pt.TestHelper, root: files.FilePath) ? =>
    let f = _ReceiverFixture
    let d = _SubDir(h, root, "retry")?
    let marker = f.path(d, "receiver.init")?
    _CoordApp.write_raw(marker, "")?
    let fail = _LedgerTrace("entry", 1)
    _LedgerStorage.init(d, f.gen(), fail) as String
    h.assert_true(fail.hit)
    h.assert_eq[USize](0, fail.generated)
    h.assert_false(f.path(d, "receiver.lock")?.exists())
    h.assert_true(marker.exists())
    let rename = _LedgerTrace("publish")
    _LedgerStorage.init(d, f.gen(), rename) as String
    h.assert_true(rename.hit)
    for marked in [true; false].values() do
      let retry = _LedgerTrace("publish")
      _LedgerStorage.init(d, _FixedClusterGen(f.other()), retry) as String
      h.assert_true(retry.hit)
      h.assert_eq[USize](0, retry.generated)
      h.assert_eq[Bool](marked, marker.exists())
      if marked then
        let confirm = _LedgerTrace("confirm")
        _LedgerStorage.init(d, f.gen(), confirm) as String
        h.assert_true(confirm.hit)
      end
    end
    f.check(h, d, f.id())?

  fun _read(h: pt.TestHelper, root: files.FilePath) ? =>
    let f = _ReceiverFixture
    let d = _SubDir(h, root, "read")?
    _LedgerStorage.init(d, f.gen()) as _Bytes
    for point in
      ["lock"; "unlock"; "open"; "read"; "read-close"; "eof"].values()
    do
      for retry in [false; true].values() do
        let io =
          if point == "eof" then _LedgerTrace("read", 1)
          else _LedgerTrace(point)
          end
        if retry then
          _LedgerStorage.init(d, _FixedClusterGen(f.other()), io) as String
          h.assert_eq[USize](0, io.generated)
        else
          f.reject(h, _LedgerStorage.load(d, f.id(), io))
        end
        h.assert_true(io.hit, point)
        h.assert_eq[String]("fail", io.calls(io.calls.size() - 1)?)
        f.check(h, d, f.id())?
      end
    end
