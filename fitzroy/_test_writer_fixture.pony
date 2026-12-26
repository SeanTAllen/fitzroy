use files = "files"
use pt = "pony_test"

class \nodoc\ _WriterInventory
  let _root: files.FilePath
  embed _entries: Array[(String, (_Bytes | None))] =
    Array[(String, (_Bytes | None))]

  new create(root: files.FilePath) ? =>
    _root = root
    let dir = files.Directory(root)?
    try
      for name in dir.entries()?.values() do
        if dir.infoat(name)?.directory then
          _entries.push((name, None))
        else
          let file = _ReceiverFixture.path(root, name)?
          _entries.push((name, _bytes(file)?))
        end
      end
    else error
    then
      dir.dispose()
    end

  fun _bytes(file: files.FilePath): _Bytes ? =>
    if files.FileInfo(file)?.size == 0 then [] else _ReadAllBytes(file)? end

  fun check(h: _SnapCheck) ? =>
    let dir = files.Directory(_root)?
    try
      h.assert_eq[USize](_entries.size(), dir.entries()?.size())
      for (name, data) in _entries.values() do
        match \exhaustive\ data
        | None => h.assert_true(dir.infoat(name)?.directory, name)
        | let expected: _Bytes =>
          let path = _ReceiverFixture.path(_root, name)?
          h.assert_array_eq[U8](expected, _bytes(path)?, name)
        end
      end
    else error
    then
      dir.dispose()
    end

primitive \nodoc\ _WriterFixture
  fun held(root: files.FilePath): Bool =>
    try
      let dir = _StorageUtil.open_dir_fd(root) as _OwnedFD
      let free = _FileLocks.exclusive(dir.fd()) is None
      dir.dispose()
      let name = _ReceiverFixture.path(root, "receiver.lock")?
      let lock = _OpenTestFD(name, true) as _OwnedFD
      let busy = _FileLocks.exclusive(lock.fd()) is _StoreLocked
      lock.dispose()
      free and busy
    else false
    end

  fun restricted(root: files.FilePath): files.FilePath ? =>
    let required: Array[_StorageCap] val =
      [ files.FileLookup; files.FileRead; files.FileWrite; files.FileCreate
        files.FileRemove; files.FileRename; files.FileStat; files.FileSync
        files.FileChmod ]
    let caps = recover trn files.FileCaps end
    for cap in required.values() do caps.set(cap) end
    files.FilePath.from(root, ".", consume caps)?

  fun move(s: _History, cp: USize, name: String) ? =>
    let path = s.file(cp)?
    let target = _ReceiverFixture.path(s.dir, name)?
    _CoordApp.write_raw(target, _ReadAllBytes(path)?)?
    if not path.remove() then error end

  fun seed(d: files.FilePath, promoted: Bool): _History ? =>
    let s = _History(d)?
    s.add(2, 1, 3, ["seen".array()])?
    s.add(9, 4, 7, ["".array(); "held".array()])?
    if not promoted then move(s, 2, "attempt.9.2")? end
    s.publish(1, _LedgerPrepared(s.receipts(1)?))?
    s

  fun drive(opener: _OpenLedger): _VerifiedLedger ? =>
    var i: USize = 0
    while i < 20 do
      match opener.step()
      | _StepProgress => i = i + 1
      | let owner: _VerifiedLedger => return owner
      else error
      end
    end
    opener.dispose()
    error

  fun reopen(d: files.FilePath) ? =>
    (_LedgerStorage.load(d, _ReceiverFixture.id()) as _LockedLedger).dispose()

class \nodoc\ _WriterProbe is _LedgerOps
  let _dir: files.FilePath
  embed trace: _LedgerTrace
  var events: USize = 0
  var opens: USize = 0
  var closes: USize = 0
  var work: USize = 0
  var probes: USize = 0
  var syncs: USize = 0
  var locked: Bool = true

  new create(dir: files.FilePath, point: String = "", skip: USize = 0) =>
    _dir = dir
    trace = _LedgerTrace(point, skip)

  fun ref fail_unlock(): Bool => trace.fail_unlock()

  fun ref fail(point: String): Bool =>
    events = events + 1
    match point
    | "committed-stat" | "attempt-stat" => probes = probes + 1
    | "verified" =>
      syncs = syncs + 1
      locked = locked and _WriterFixture.held(_dir)
    end
    trace.fail(point)

  fun ref after(point: String) =>
    events = events + 1
    trace.after(point)
    match point
    | "segment-open" | "prepared-open" => opens = opens + 1
    | "segment-close" | "prepared-close" =>
      closes = closes + 1
      locked = locked and _WriterFixture.held(_dir)
    | "header" | "record" | "trailer"
    | "prepared-header" | "prepared-record" | "prepared-trailer" =>
      work = work + 1
    end

class \nodoc\ _DriveWriter
  let _h: _SnapCheck
  let _dir: files.FilePath
  embed io: _WriterProbe
  embed opener: _OpenLedger

  new create(
    h: _SnapCheck,
    dir: files.FilePath,
    fault: String = "",
    skip: USize = 0,
    id: _Bytes = _ReceiverFixture.id())
  =>
    _h = h
    _dir = dir
    io = _WriterProbe(dir, fault, skip)
    opener = _OpenLedger(dir, id, io)

  fun ref apply(): _OpenResult =>
    var n: USize = 0
    while n < 96 do
      let work = io.work
      let result = opener.step()
      _h.assert_true((io.work - work) <= 1)
      if n == 0 then
        _h.assert_eq[USize](0, io.opens + io.probes + io.syncs)
      end
      if result isnt _StepProgress then
        retired()
        return result
      end
      n = n + 1
    end
    _h.fail("writer did not finish verification")
    opener.dispose()
    _LedgerClosed

  fun ref retired() =>
    let before = io.events
    _h.assert_true(opener.step() is _LedgerClosed)
    opener.dispose()
    opener.dispose()
    _h.assert_true(opener.step() is _LedgerClosed)
    _h.assert_eq[USize](before, io.events)
    _h.assert_eq[USize](io.opens, io.closes)
    _h.assert_true(io.locked)

  fun ref verified(location: (_PreparedLocation | None)): _VerifiedLedger ? =>
    let owner = apply() as _VerifiedLedger
    _h.assert_is[(_PreparedLocation | None)](location, owner.location)
    _h.assert_true(_WriterFixture.held(_dir))
    _h.assert_eq[USize](1, io.syncs)
    _h.assert_eq[String]("verified", io.trace.calls(io.trace.calls.size() - 1)?)
    owner

  fun ref reject(reason: String) ? =>
    let message = apply() as String
    _h.assert_true(message.contains(reason), message)
    _h.assert_eq[USize](0, io.syncs)
    _WriterFixture.reopen(_dir)?
