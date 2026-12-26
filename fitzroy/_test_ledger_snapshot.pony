use files = "files"
use pt = "pony_test"

primitive \nodoc\ _Snapshots
  fun history(h: pt.TestHelper): _History ? =>
    _History(_ReceiverFixture.root(h)?)?
      .> add(2, 2, 3, ["first".array(); "other".array()])?
      .> add(2, 5, 6, [])?
      .> add(9, 8, 10, ["last".array()])?
      .> publish(3)?

  fun writer(d: files.FilePath): _LedgerDirectory ? =>
    match _LedgerStorage._open(d, false, None)
    | (let dir: _LedgerDirectory, _) => dir
    else error
    end

  fun failure(h: _SnapCheck, path: files.FilePath): String ? =>
    let probe = _SnapshotProbe
    let snap = _LedgerSnapshot(path, probe)
    _PullSnapshot(h, snap, probe).failure()?

  fun read(h: _SnapCheck, s: _History, cut: USize, path: files.FilePath) ? =>
    let probe = _SnapshotProbe
    s.check(h, cut, _LedgerSnapshot(path, probe), probe)?

class \nodoc\ iso _TestSnapshotHistory is pt.UnitTest
  fun name(): String => "ledger/snapshot/history"

  fun apply(h: pt.TestHelper) ? =>
    let root = _ReceiverFixture.root(h)?
    let gen =
      recover
        pt.Generators.zip2[U16, U8](pt.Generators.u16(), pt.Generators.u8(0, 6))
      end
    h.for_all[(U16, U8)](gen)(
      {(sample, check)(root) =>
        try
          (let mask, let cut) = sample
          let d = files.FilePath.mkdtemp(root, "sample")?
          let s = _History(d)?
          var i: U64 = 0
          while i < 6 do
            let bits = (mask >> (i * 2).u16()) and 3
            let data: _Bytes = [0; i.u8(); 255; mask.u8()]
            let records: Array[_Bytes] val =
              match bits
              | 0 | 1 => []
              | 2 => [data]
              else [data; "".array()]
              end
            s.add(1 + (i / 2), (3 * i) + 2, (3 * i) + 3, records)?
            i = i + 1
          end
          s.publish(cut.usize())?
          _Snapshots.read(check, s, cut.usize(), d)?
        else check.fail("snapshot did not match the generated history")
        end
      })?
    let long = _History(_ReceiverFixture.root(h)?)?
    var cp: U64 = 1
    while cp <= 9 do
      long.add(cp, cp, cp, [])?
      cp = cp + 1
    end
    long.add(10, 11, U64.max_value(), ["".array()])?
    long.publish(10)?
    _Snapshots.read(h, long, 10, long.dir)?
    let huge: String = "s".repeat_str(1_048_576)
    let b = _SegmentFixture.binding()?
    let full = _LedgerBinding(b.receiver, b.lineage, huge, huge)?
    let s = _History(_ReceiverFixture.root(h)?, full)?
    s.add(1, 1, 2, [huge.array()])?
    s.publish(1)?
    _Snapshots.read(h, s, 1, s.dir)?
    _frames(h)?

  fun _frames(h: pt.TestHelper) ? =>
    let s = _History(_ReceiverFixture.root(h)?)?
    let out = _CaptureImage
    let seal = _Segment.sealer(s.binding, 1, None, 100) as _SegmentSealer
    let w = _Segment.writer(out, s.binding, 1, None, 100) as _SegmentWriter
    seal.add(1, 4, 1, ["a"]) as None
    seal.add(2, 4, 2, ["b"]) as None
    seal.add(3, 6, 1, ["c"]) as None
    w.add(1, 4, 1, ["a"]) as None
    w.add(2, 4, 2, ["b"]) as None
    w.add(3, 6, 1, ["c"]) as None
    let head = w.finish(seal.finish(7) as _LedgerReceipt) as _LedgerReceipt
    _CoordApp.write_raw(s.file(1)?, out.data())?
    s.put(_RestoreLedger(s.binding, 2, head, None) as _LedgerState)?
    let io = _SnapshotProbe
    let input = _PullSnapshot(h, _LedgerSnapshot(s.dir, io), io)
    input() as _SnapshotHeader
    h.assert_eq[U64](3, (input() as _SnapshotInterval).count)
    input() as _ProvisionalRecord
    input() as _ProvisionalRecord
    let last = input() as _ProvisionalRecord
    h.assert_eq[U64](3, last.sequence)
    h.assert_eq[U64](6, last.frame)
    h.assert_eq[U64](1, last.ordinal)
    h.assert_array_eq[U8]("c".array(), last.payload)
    h.assert_true(input() is _SnapshotEnd)
    input.retired()

class \nodoc\ iso _TestSnapshotAuthority is pt.UnitTest
  fun name(): String => "ledger/snapshot/authority"

  fun apply(h: pt.TestHelper) ? =>
    let f = _ReceiverFixture
    let d = f.root(h)?
    let s = _History(d)?
    let read = _limited(d, files.FileSeek)?
    let probe = _SnapshotProbe
    s.check(h, 0, _LedgerSnapshot(read, probe), probe, false)?
    s.add(1, 1, 10, [])?
    let first = s.receipts(0)?
    _WriteAllBytes(s.file(1)?, _SegmentFixture.filtered())?
    for next in
      [as _LedgerNext: None; _LedgerPrepared(first); _LedgerAborted(first)]
        .values()
    do
      s.publish(0, next)?
      _Snapshots.read(h, s, 0, read)?
    end
    s.publish(1)?
    let missing = _SnapshotProbe
    let snap = _LedgerSnapshot(read, missing)
    h.assert_eq[String](
      "receiver / snapshot / missing seek permission",
      _PullSnapshot(h, snap, missing).failure()?)
    h.assert_eq[USize](0, missing.opens)
    for cap in [files.FileLookup; files.FileStat; files.FileRead].values() do
      h.assert_eq[String](
        "receiver / snapshot / missing file capabilities",
        _Snapshots.failure(h, _limited(d, cap)?)?)
    end
    let fd = _StorageUtil.open_dir_fd(d) as _OwnedFD
    h.assert_true(_FileLocks.exclusive(fd.fd()) is None)
    _Snapshots.read(h, s, 1, _limited(d, None)?)?
    fd.dispose()
    _invalid(h, d)?

  fun _limited(
    d: files.FilePath,
    missing: (_StorageCap | files.FileSeek | None))
    : files.FilePath ?
  =>
    let caps = recover trn files.FileCaps end
    for cap in
      [files.FileLookup; files.FileRead; files.FileStat; files.FileSeek]
        .values()
    do
      if cap isnt missing then caps.set(cap) end
    end
    files.FilePath.from(d, ".", consume caps)?

  fun _invalid(h: pt.TestHelper, d: files.FilePath) ? =>
    let f = _ReceiverFixture
    let path = f.path(d, "receiver")?
    let saved = _ReadAllBytes(path)?
    _Snapshots.failure(h, path)?
    _Snapshots.failure(h, f.path(d, "missing")?)?
    for file in
      [ "receiver.init"; "lock"; "current"; "pending"; "epoch"
        "epoch.pending"; "prepared" ].values()
    do
      let foreign = f.path(d, file)?
      _CoordApp.write_raw(foreign, "keep")?
      _Snapshots.failure(h, d)?
      h.assert_array_eq[U8]("keep".array(), _ReadAllBytes(foreign)?)
      h.assert_true(foreign.remove())
    end
    let tmp = f.path(d, "receiver.tmp")?
    h.assert_true(tmp.mkdir())
    _Snapshots.failure(h, d)?
    h.assert_true(tmp.remove())
    let lock = f.path(d, "receiver.lock")?
    _WriteAllBytes(lock, "lock".array())?
    _Snapshots.failure(h, d)?
    h.assert_array_eq[U8]("lock".array(), _ReadAllBytes(lock)?)
    h.assert_true(lock.remove())
    _Snapshots.failure(h, d)?
    h.assert_true(lock.mkdir())
    _Snapshots.failure(h, d)?
    h.assert_true(lock.remove())
    _CoordApp.write_raw(lock, "")?
    h.assert_array_eq[U8](saved, _ReadAllBytes(path)?)
    let bad = saved.clone()
    bad(4)? = 255
    let large = _LedgerFixture.bytes(0, 2_097_449)
    for data in [as _Bytes: saved.trim(0, 5); consume bad; large].values() do
      _WriteAllBytes(path, data)?
      _Snapshots.failure(h, d)?
      h.assert_array_eq[U8](data, _ReadAllBytes(path)?)
    end
    h.assert_true(path.remove())
    _Snapshots.failure(h, d)?
    h.assert_true(path.mkdir())
    _Snapshots.failure(h, d)?
    h.assert_true(files.FileInfo(path)?.directory)

class \nodoc\ iso _TestSnapshotPublication is pt.UnitTest
  fun name(): String => "ledger/snapshot/publication"

  fun apply(h: pt.TestHelper) ? =>
    let f = _ReceiverFixture
    let s = _Snapshots.history(h)?
    let d = s.dir
    s.publish(1, _LedgerPrepared(s.receipts(1)?))?
    let probe = _SnapshotProbe
    let old = _LedgerSnapshot(d, probe)
    h.assert_true(old.step() is _StepProgress)
    h.assert_eq[USize](1, probe.pins)
    h.assert_eq[USize](0, probe.reads)
    let writer = _Snapshots.writer(d)?
    try
      _LedgerManifestIO.install(writer, s.state(2)?) as None
      s.check(h, 1, old, probe)?
      h.assert_true(probe.reads > 0)
      h.assert_eq[USize](1, probe.pins)
      _Snapshots.read(h, s, 2, d)?
      let before = _SnapshotProbe
      let newer = s.state(3)?
      before.action =
        {ref(point: String)(writer, newer, h) =>
          if point == "manifest-stat" then
            h.assert_true(_LedgerManifestIO.install(writer, newer) is None)
          end
        }
      s.check(h, 3, _LedgerSnapshot(d, before), before)?
      _interleave(h, s)?
      h.assert_true(_LedgerStorage.load(d, f.id()) is _StoreLocked)
    else error
    then
      writer.dispose()
    end
    let tmp = f.path(d, "receiver.tmp")?
    let next = s.file(4)?
    _CoordApp.write_raw(tmp, _ManifestFixture.fresh())?
    _CoordApp.write_raw(next, "bad")?
    let info = files.FileInfo(tmp)?
    _Snapshots.read(h, s, 3, d)?
    h.assert_true(_StorageUtil.same_inode(info, files.FileInfo(tmp)?))
    h.assert_array_eq[U8](_ManifestFixture.fresh(), _ReadAllBytes(tmp)?)
    h.assert_array_eq[U8]("bad".array(), _ReadAllBytes(next)?)

  fun _interleave(h: pt.TestHelper, s: _History) ? =>
    let a = _SnapshotProbe
    let b = _SnapshotProbe
    let first = _LedgerSnapshot(s.dir, a)
    let second = _LedgerSnapshot(s.dir, b)
    var n: USize = 0
    while n < 4 do
      h.assert_true(first.step() is _StepProgress)
      h.assert_true(second.step() is _StepProgress)
      n = n + 1
    end
    h.assert_eq[USize](1, a.opens)
    h.assert_eq[USize](0, a.closes)
    h.assert_eq[USize](1, b.opens)
    h.assert_eq[USize](0, b.closes)
    first.dispose()
    _PullSnapshot(h, first, a).retired()
    s.check(h, 3, second, b)?

class \nodoc\ iso _TestSnapshotIntegrity is pt.UnitTest
  fun name(): String => "ledger/snapshot/integrity"

  fun apply(h: pt.TestHelper) ? =>
    for replay in [false; true].values() do
      for kind in
        [ "missing"; "link"; "digest"; "short"; "extra"; "alternative" ]
          .values()
      do
        let s = _Snapshots.history(h)?
        let io = _SnapshotProbe
        let pull = _PullSnapshot(h, _LedgerSnapshot(s.dir, io), io)
        if replay then pull() as _SnapshotHeader end
        let cp = _damage(h, s, kind)?
        let msg = pull.failure(replay)?
        let pass = if replay then "replay" else "verify" end
        let expected: String = "receiver / " + pass + " / " + cp + " / "
        h.assert_true(msg.contains(expected), msg)
        if kind == "link" then
          h.assert_eq[String](expected + "header mismatch", msg)
        elseif (kind == "short") and replay then
          h.assert_eq[String](expected + "segment too short", msg)
        elseif kind == "alternative" then
          h.assert_eq[String](expected + "committed receipt mismatch", msg)
        end
      end
    end
    let s = _Snapshots.history(h)?
    let r = s.receipts(2)?
    for field in ["epoch"; "position"; "count"].values() do
      let epoch = if field == "epoch" then r.epoch + 1 else r.epoch end
      let pos = if field == "position" then r.position + 1 else r.position end
      let count = if field == "count" then r.count + 1 else r.count end
      let changed =
        _LedgerReceipt(
          s.binding, epoch, 3, r.base, r.previous, pos, count, r.digest)
      s.put(_RestoreLedger(s.binding, 100, changed, None) as _LedgerState)?
      h.assert_eq[String](
        "receiver / verify / 3 / committed receipt mismatch",
        _Snapshots.failure(h, s.dir)?)
    end

  fun _damage(h: pt.TestHelper, s: _History, kind: String): String ? =>
    if kind == "missing" then
      h.assert_true(s.file(2)?.remove())
      return "2"
    end
    let path = s.file(3)?
    let bytes = _ReadAllBytes(path)?
    match kind
    | "link" =>
      let other = _ExpectedInterval(2, 5, 6, ["extra".array()])
      s.write(2, other, s.receipts(0)?)?
    | "digest" =>
      let bad = bytes.clone()
      bad(89)? = bad(89)? xor 1
      _WriteAllBytes(path, consume bad)?
    | "short" => _WriteAllBytes(path, bytes.trim(0, 116))?
    | "extra" => _WriteAllBytes(path, _Join([bytes; "!"]))?
    | "alternative" =>
      let other = _ExpectedInterval(9, 8, 10, ["lost".array()])
      s.write(3, other, s.receipts(1)?)?
    else error
    end
    "3"

class \nodoc\ iso _TestSnapshotPreview is pt.UnitTest
  fun name(): String => "ledger/snapshot/preview"

  fun apply(h: pt.TestHelper) ? =>
    let s = _History(_ReceiverFixture.root(h)?)?
    s.add(1, 1, 10, [])?
    s.publish(1)?
    let file = s.file(1)?
    let original = _ReadAllBytes(file)?
    h.assert_eq[USize](117, original.size())
    let inode = files.FileInfo(file)?
    for i in [as USize: 68; 76; 84; 85].values() do
      let io = _SnapshotProbe
      let snap = _LedgerSnapshot(s.dir, io)
      let input = _PullSnapshot(h, snap, io)
      input() as _SnapshotHeader
      let changed = original.clone()
      changed(i)? = changed(i)? xor 1
      _WriteAllBytes(file, consume changed)?
      // Restore the bytes in place so the open descriptor reads a valid
      // trailer during the sequential checks.
      io.action =
        {ref(point: String)(h, file, original) =>
          if point == "preview" then
            try _WriteAllBytes(file, original)?
            else h.fail("could not restore the trailer")
            end
          end
        }
      if i == 68 then
        h.assert_eq[String](
          "receiver / replay / 1 / invalid trailer", input.failure(true)?)
        _WriteAllBytes(file, original)?
      else
        h.assert_eq[String](
          "receiver / replay / 1 / trailer changed", input.failure(true)?)
        h.assert_eq[USize](1, io.previews)
      end
      h.assert_true(_StorageUtil.same_inode(inode, files.FileInfo(file)?))
    end

class \nodoc\ iso _TestSnapshotFaults is pt.UnitTest
  fun name(): String => "ledger/snapshot/faults"

  fun apply(h: pt.TestHelper) ? =>
    let s = _Snapshots.history(h)?
    let stat = _SnapshotProbe("manifest-stat")
    let before = _LedgerSnapshot(s.dir, stat)
    h.assert_eq[String](
      "receiver / snapshot / manifest stat failed",
      _PullSnapshot(h, before, stat).failure()?)
    h.assert_true(stat.hit)
    for (point, expected) in
      [ ("open", "receiver / snapshot / manifest open failed")
        ("read", "receiver / storage / manifest read failed")
        ("read-close", "receiver / storage / manifest close failed") ]
        .values()
    do
      let probe = _SnapshotProbe(point)
      let snap = _LedgerSnapshot(s.dir, probe)
      let msg = _PullSnapshot(h, snap, probe).failure()?
      h.assert_eq[String](expected, msg)
      h.assert_true(probe.hit)
    end
    // The first interval has two records. The third next reads its trailer.
    for replay in [false; true].values() do
      let pass = if replay then "replay" else "verify" end
      for (point, number, reason) in
        [ as (String, USize, String):
          ("segment-open", 1, "open failed")
          ("header", 1, "header read failed")
          ("next", 1, "read failed")
          ("next", 3, "read failed")
          ("segment-close", 1, "close failed") ].values()
      do
        let skip =
          if not replay then USize(0)
          elseif point == "next" then USize(6)
          else USize(3)
          end
        let probe = _SnapshotProbe(point, skip + number)
        let snap = _LedgerSnapshot(s.dir, probe)
        let pull = _PullSnapshot(h, snap, probe)
        if replay then pull() as _SnapshotHeader end
        h.assert_eq[String](
          "receiver / " + pass + " / 1 / " + reason, pull.failure(replay)?)
        h.assert_true(probe.hit)
      end
    end
    for (point, reason) in
      [ ("seek", "trailer seek failed")
        ("preview", "trailer read failed")
        ("rewind", "rewind failed") ].values()
    do
      let probe = _SnapshotProbe(point, 2)
      let snap = _LedgerSnapshot(s.dir, probe)
      let input = _PullSnapshot(h, snap, probe)
      input() as _SnapshotHeader
      h.assert_eq[String](
        "receiver / replay / 2 / " + reason, input.failure(true)?)
      h.assert_true(probe.hit)
    end
    _short(h)?

  fun _short(h: pt.TestHelper) ? =>
    let bytes = _ManifestFixture.pending()
    let io = _LedgerIO(None)
    for width in [as USize: 1; 7; 32].values() do
      let input = _ReadImage(bytes, width)
      let result = _LedgerManifestIO._read(input, io)
      h.assert_array_eq[U8](bytes, result as _Bytes)
      h.assert_true(input.requested <= (65_536 + (2 * bytes.size())))
    end
    let long = _ReadImage(bytes)
    long.extra = true
    long.eof = files.FileOK
    let extra = _ReadImage(bytes)
    extra.extra = true
    for bad in
      [ _ReadImage(bytes, 0); _ReadImage(bytes, 1, 1); long; extra ].values()
    do
      h.assert_eq[String](
        "receiver / storage / manifest read failed",
        _LedgerManifestIO._read(bad, io) as String)
    end

class \nodoc\ iso _TestSnapshotLifetime is pt.UnitTest
  fun name(): String => "ledger/snapshot/lifetime"

  fun apply(h: pt.TestHelper) ? =>
    let s = _Snapshots.history(h)?
    var cancel: USize = 0
    var finished = false
    while (cancel < 32) and (not finished) do
      let probe = _SnapshotProbe
      let snap = _LedgerSnapshot(s.dir, probe)
      var i: USize = 0
      while i < cancel do
        match snap.step()
        | _SnapshotEnd => finished = true
        | let err: String => h.fail(err)
        | _LedgerClosed => h.fail("premature close")
        end
        i = i + 1
      end
      snap.dispose()
      _PullSnapshot(h, snap, probe).retired()
      cancel = cancel + 1
    end
    h.assert_true(finished)
    let caps = recover trn files.FileCaps .> all() end
    caps.unset(files.FileSeek)
    let path = files.FilePath.from(s.dir, ".", consume caps)?
    for stop in ["done"; "dispose"; "failure"; "owner"].values() do
      _borrow(h, s, path, stop)?
    end

  fun _borrow(h: pt.TestHelper, s: _History, d: files.FilePath, stop: String)
    ?
  =>
    let fault = if stop == "failure" then "next" else "" end
    let io = _SnapshotProbe(fault)
    (let dir, _) =
      _LedgerStorage._open(d, false, io) as (_LedgerDirectory, _ProvisionStage)
    let manifest = _LedgerManifestIO.read(dir) as _LedgerState
    let v = _PrefixVerifier(dir, manifest)
    h.assert_true(v.step() is _StepProgress)
    match stop
    | "owner" =>
      dir.dispose()
      h.assert_eq[String](
        "receiver / prefix / directory closed", v.step() as String)
      h.assert_eq[USize](1, io.work)
    | "dispose" => v.dispose()
    | "failure" =>
      v.step() as String
      h.assert_true(io.hit)
    | "done" =>
      var n: USize = 0
      while n < 7 do
        h.assert_true(v.step() is _StepProgress)
        n = n + 1
      end
      h.assert_true(v.step() is _StepDone)
    end
    io.check(h)
    h.assert_eq[USize](0, io.previews)
    h.assert_true(v.step() is _LedgerClosed)
    if stop != "owner" then
      _LedgerManifestIO.read(dir) as _LedgerState
      h.assert_true(_LedgerStorage.load(d, s.binding.receiver) is _StoreLocked)
      let newer = _PrefixVerifier(dir, manifest)
      h.assert_true(newer.step() is _StepProgress)
      v.dispose()
      h.assert_true(v.step() is _LedgerClosed)
      if stop != "failure" then
        h.assert_true(newer.step() is _StepProgress)
      end
      newer.dispose()
      io.check(h)
    end
    dir.dispose()

class \nodoc\ iso _TestSnapshotPrefetch is pt.UnitTest
  fun name(): String => "ledger/snapshot/prefetch"

  fun apply(h: pt.TestHelper) ? =>
    let root = _ReceiverFixture.root(h)?
    let path = _ReceiverFixture.path(root, "data")?
    let data = "abcdefghijklmnopqrst".array()
    _CoordApp.write_raw(path, _SegmentFixture.filtered())?
    (let dir, let raw) =
      _StorageUtil.open_directory(root) as (files.Directory, _OwnedFD)
    let opened = _StorageUtil.open_regular_sized(dir, raw, "data")
    raw.dispose()
    dir.dispose()
    (let file, let size) = opened as (_OwnedFD, USize)
    h.assert_eq[USize](117, size)
    let small = _FileImageInput(file, size)
    try
      _WriteAllBytes(path, "a".repeat_str(500).array())?
      _check(h, file, small, 1, "a", 117)
    else error
    then
      small.dispose()
    end
    for first in [as USize: 1; 8].values() do
      _CoordApp.write_raw(path, data.trim(0, 1))?
      let fd = _OpenTestFD(path, false) as _OwnedFD
      let input = _FileImageInput(fd, 8)
      try
        // Extend the file after each short read so the reader can continue.
        _check(h, fd, input, first, "a", 1)
        _WriteAllBytes(path, data)?
        _check(h, fd, input, 1, "b", 3)
        _check(h, fd, input, 2, "cd", 7)
        _check(h, fd, input, 2, "ef", 7)
        _WriteAllBytes(path, data.trim(0, 8))?
        _check(h, fd, input, 2, "gh", 8)
        _WriteAllBytes(path, data)?
        _check(h, fd, input, 1, "i", 10)
      else error
      then
        input.dispose()
      end
    end

  fun _check(
    h: pt.TestHelper,
    fd: _OwnedFD,
    input: _FileImageInput,
    size: USize,
    expected: String,
    offset: I64)
  =>
    let data: _Bytes = input.read(size)
    h.assert_array_eq[U8](expected.array(), data)
    ifdef posix then
      h.assert_eq[I64](offset, @pony_os_lseek(fd.fd(), I64(0), I32(1)))
    end
