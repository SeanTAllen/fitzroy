use buffered = "buffered"
use files = "files"
use pt = "pony_test"

use @mkfifo[I32](pathname: Pointer[U8] tag, mode: U32) if posix
use @pipe[I32](fds: Pointer[I32] tag) if posix
use @symlink[I32](target: Pointer[U8] tag, linkpath: Pointer[U8] tag) if posix
use @unlink[I32](pathname: Pointer[U8] tag) if posix

type _StorageCap is
  ( files.FileLookup
  | files.FileRead
  | files.FileWrite
  | files.FileCreate
  | files.FileRemove
  | files.FileRename
  | files.FileStat
  | files.FileSync
  | files.FileChmod )

class \nodoc\ iso _TestStorageRoundtrip is pt.UnitTest
  fun name(): String => "storage/roundtrip"

  fun apply(h: pt.TestHelper) ? =>
    let auth = files.FileAuth(h.env.root)
    let prefix =
      ifdef posix then "/tmp/fitzroy-storage-rt-" else "fitzroy-storage-rt-" end
    let dir = files.FilePath.mkdtemp(auth, prefix)?
    h.dispose_when_done(_RemoveDir(dir))
    _roundtrip(h, dir)?
    _buffer_boundaries(h, dir)?
    _large_entry_roundtrip(h, dir)?
    _chunk_property(h, dir)?

  fun _roundtrip(h: pt.TestHelper, dir: files.FilePath) ? =>
    let spec = _StorageTestSpec()?
    let store = _Storage.open(dir) as _CheckpointStore
    try
      h.assert_false(store.has_checkpoint() as Bool)
      h.assert_true(store.restore(spec) is _NoCheckpoint)

      let original: _Driver = spec.bind()
      var i: USize = 0
      while i < 100 do
        _StorageHelper._drive_one(original, "w" + (i % 5).string())?
        i = i + 1
      end
      let snap = store.snapshot(original, 1, 1) as _StoreSnapshot
      h.assert_eq[U64](100, snap.position())
      h.assert_true(original.paused())
      let snap_steps = _FinishStoreSnap(h, snap)?
      h.assert_true(snap_steps > 1)
      h.assert_true(original.idle())
      h.assert_true(store.has_checkpoint() as Bool)

      let pending = files.FilePath.from(dir, "pending", dir.caps)?
      h.assert_false(pending.exists())
      let lock_info =
        files.FileInfo(files.FilePath.from(dir, "lock", dir.caps)?)?
      let cur_info =
        files.FileInfo(files.FilePath.from(dir, "current", dir.caps)?)?
      ifdef posix then
        h.assert_eq[U32](0x180, lock_info.mode.u32())
        h.assert_eq[U32](0x180, cur_info.mode.u32())
      end

      let rest = store.restore(spec, 1, 1) as _StoreRestore
      (let restored_iso, let rest_steps) = _FinishStoreRestore(h, rest)?
      let restored: _Driver = consume restored_iso
      h.assert_true(rest_steps > 1)
      h.assert_eq[U64](100, restored.completed())

      var j: USize = 0
      while j < 10 do
        let word: String val = "w" + (j % 5).string()
        let exp = _StorageHelper._drive_one(original, word)?
        let act = _StorageHelper._drive_one(restored, word)?
        h.assert_eq[String](exp, act)
        j = j + 1
      end

      let snap2 = store.snapshot(original, 4, 65_536) as _StoreSnapshot
      h.assert_eq[U64](110, snap2.position())
      _FinishStoreSnap(h, snap2)?
    else error
    then
      store.dispose()
    end

    let reopened = _Storage.open(dir) as _CheckpointStore
    try
      h.assert_true(reopened.has_checkpoint() as Bool)
      let rest2 = reopened.restore(spec, 4, 65_536) as _StoreRestore
      (let d2_iso, _) = _FinishStoreRestore(h, rest2)?
      let d2: _Driver = consume d2_iso
      h.assert_eq[U64](110, d2.completed())
      h.assert_eq[String]("w0=23", _StorageHelper._drive_one(d2, "w0")?)
    else error
    then
      reopened.dispose()
    end

  fun _buffer_boundaries(h: pt.TestHelper, dir: files.FilePath) ? =>
    let sizes: Array[USize] val = [0; 1; 65_535; 65_536; 65_537; 131_072]
    for size in sizes.values() do
      let payload = _PatternBytes(size, 0x37)
      let fpath = files.FilePath.from(dir, "buf-" + size.string(), dir.caps)?
      let out = _OpenTestOut(fpath)?
      try
        h.assert_true(out.writev([]))
        h.assert_true(out.writev([as ByteSeq: ""]))
        if size > 0 then
          h.assert_true(out.writev([as ByteSeq: payload]))
        end
        h.assert_true(out.sync_and_close() is None)
        h.assert_false(out.writev([as ByteSeq: "x"]))
        h.assert_eq[String](
          "checkpoint / storage / write failed", out.flush() as String)
        h.assert_eq[String](
          "checkpoint / storage / sync failed", out.sync_and_close() as String)
      else error
      then
        out.dispose()
      end

      let inp = _OpenTestIn(fpath)?
      let got = recover iso Array[U8](size) end
      var remaining = size
      while remaining > 0 do
        let ask = remaining.min(1000)
        let chunk: Array[U8] val = inp.read(ask)
        h.assert_true(inp.errno() is files.FileOK)
        h.assert_true(chunk.size() > 0)
        h.assert_true(chunk.size() <= ask)
        got.copy_from(chunk, 0, got.size(), chunk.size())
        remaining = size - got.size()
      end
      let eof = inp.read(1)
      h.assert_eq[USize](0, eof.size())
      h.assert_true(inp.errno() is files.FileEOF)
      let eof2 = inp.read(1)
      h.assert_eq[USize](0, eof2.size())
      h.assert_true(inp.errno() is files.FileEOF)
      h.assert_array_eq[U8](payload, consume got)
      inp.dispose()
      fpath.remove()
    end

    let exact_path = files.FilePath.from(dir, "buf-exact", dir.caps)?
    let eout = _OpenTestOut(exact_path)?
    let half = _PatternBytes(32_768, 0x11)
    let almost = _PatternBytes(65_535, 0x22)
    h.assert_true(eout.writev([as ByteSeq: half; half]))
    h.assert_true(eout.writev([as ByteSeq: almost]))
    h.assert_true(eout.writev([as ByteSeq: "A"]))
    h.assert_true(eout.writev([as ByteSeq: "B"]))
    h.assert_true(eout.flush() is None)
    eout.dispose()
    h.assert_false(eout.writev([as ByteSeq: "C"]))
    let exact_bytes = _ReadAllBytes(exact_path)?
    h.assert_eq[USize](65_536 + 65_537, exact_bytes.size())
    h.assert_array_eq[U8](half, exact_bytes.trim(0, 32_768))
    h.assert_array_eq[U8](half, exact_bytes.trim(32_768, 65_536))
    h.assert_array_eq[U8](almost, exact_bytes.trim(65_536, 131_071))
    h.assert_eq[String]("AB", String.from_array(exact_bytes.trim(131_071)))
    exact_path.remove()

    let big = _PatternBytes(70_000, 0x5A)
    let fpath = files.FilePath.from(dir, "buf-large", dir.caps)?
    let out = _OpenTestOut(fpath)?
    h.assert_true(out.writev([as ByteSeq: "abc"]))
    h.assert_true(out.writev([as ByteSeq: big]))
    h.assert_true(out.flush() is None)
    h.assert_true(out.sync_and_close() is None)

    let inp1 = _OpenTestIn(fpath)?
    let direct: Array[U8] val = inp1.read(100_000)
    h.assert_true(inp1.errno() is files.FileOK)
    h.assert_eq[USize](70_003, direct.size())
    h.assert_eq[String]("abc", String.from_array(direct.trim(0, 3)))
    h.assert_array_eq[U8](big, direct.trim(3, 70_003))
    let large_eof = inp1.read(65_536)
    h.assert_eq[USize](0, large_eof.size())
    h.assert_true(inp1.errno() is files.FileEOF)
    inp1.dispose()

    let inp2 = _OpenTestIn(fpath)?
    let head = inp2.read(3)
    h.assert_true(inp2.errno() is files.FileOK)
    h.assert_eq[String]("abc", String.from_array(consume head))
    let full_tail: Array[U8] val = inp2.read(big.size())
    h.assert_true(inp2.errno() is files.FileOK)
    h.assert_eq[USize](big.size(), full_tail.size())
    h.assert_array_eq[U8](big, full_tail)
    let eof = inp2.read(1)
    h.assert_eq[USize](0, eof.size())
    h.assert_true(inp2.errno() is files.FileEOF)
    inp2.dispose()

    let inp3 = _OpenTestIn(fpath)?
    let z = inp3.read(0)
    h.assert_eq[USize](0, z.size())
    h.assert_true(inp3.errno() is files.FileError)
    let after_err = inp3.read(1)
    h.assert_eq[USize](0, after_err.size())
    h.assert_true(inp3.errno() is files.FileError)
    inp3.dispose()

    let inp4 = _OpenTestIn(fpath)?
    inp4.dispose()
    let after_disp = inp4.read(1)
    h.assert_eq[USize](0, after_disp.size())
    h.assert_true(inp4.errno() is files.FileError)
    fpath.remove()

    let drain_path = files.FilePath.from(dir, "buf-drain-large", dir.caps)?
    let drain_body = _PatternBytes(140_000, 0x6C)
    let dout = _OpenTestOut(drain_path)?
    h.assert_true(dout.writev([as ByteSeq: "xyz"; drain_body]))
    h.assert_true(dout.sync_and_close() is None)
    let dinp = _OpenTestIn(drain_path)?
    h.assert_eq[String]("xyz", String.from_array(dinp.read(3)))
    h.assert_true(dinp.errno() is files.FileOK)
    let drained: Array[U8] val = dinp.read(drain_body.size())
    h.assert_true(dinp.errno() is files.FileOK)
    h.assert_eq[USize](drain_body.size(), drained.size())
    h.assert_array_eq[U8](drain_body, drained)
    h.assert_eq[USize](0, dinp.read(1).size())
    h.assert_true(dinp.errno() is files.FileEOF)
    dinp.dispose()

    let dinp2 = _OpenTestIn(drain_path)?
    h.assert_eq[String]("xyz", String.from_array(dinp2.read(3)))
    let drained2: Array[U8] val = dinp2.read(200_000)
    h.assert_true(dinp2.errno() is files.FileOK)
    h.assert_eq[USize](drain_body.size(), drained2.size())
    h.assert_array_eq[U8](drain_body, drained2)
    h.assert_eq[USize](0, dinp2.read(1).size())
    h.assert_true(dinp2.errno() is files.FileEOF)
    dinp2.dispose()
    drain_path.remove()

    let edge64_path = files.FilePath.from(dir, "buf-edge64", dir.caps)?
    let edge64 = _PatternBytes(65_536, 0x4E)
    _WriteAllBytes(edge64_path, edge64)?
    let einp = _OpenTestIn(edge64_path)?
    let e0: Array[U8] val = einp.read(1)
    h.assert_true(einp.errno() is files.FileOK)
    h.assert_eq[USize](1, e0.size())
    let erest: Array[U8] val = einp.read(131_072)
    h.assert_true(einp.errno() is files.FileOK)
    h.assert_eq[USize](65_535, erest.size())
    h.assert_array_eq[U8](edge64.trim(1), erest)
    h.assert_eq[USize](0, einp.read(1).size())
    h.assert_true(einp.errno() is files.FileEOF)
    einp.dispose()
    edge64_path.remove()

    let edge70_path = files.FilePath.from(dir, "buf-edge70", dir.caps)?
    let edge70 = _PatternBytes(70_003, 0x5D)
    _WriteAllBytes(edge70_path, edge70)?
    let e70 = _OpenTestIn(edge70_path)?
    h.assert_eq[USize](3, e70.read(3).size())
    let e70_rest: Array[U8] val = e70.read(75_000)
    h.assert_true(e70.errno() is files.FileOK)
    h.assert_eq[USize](70_000, e70_rest.size())
    h.assert_array_eq[U8](edge70.trim(3), e70_rest)
    h.assert_eq[USize](0, e70.read(1).size())
    h.assert_true(e70.errno() is files.FileEOF)
    e70.dispose()
    edge70_path.remove()

    let short_path = files.FilePath.from(dir, "buf-short", dir.caps)?
    _WriteAllBytes(short_path, "0123456789".array())?
    let sinp = _OpenTestIn(short_path)?
    let b0 = sinp.read(1)
    h.assert_true(sinp.errno() is files.FileOK)
    h.assert_eq[String]("0", String.from_array(consume b0))
    let rest_bytes = sinp.read(100)
    h.assert_true(sinp.errno() is files.FileOK)
    h.assert_eq[String]("123456789", String.from_array(consume rest_bytes))
    let seof = sinp.read(1)
    h.assert_eq[USize](0, seof.size())
    h.assert_true(sinp.errno() is files.FileEOF)
    sinp.dispose()
    short_path.remove()

    ifdef posix then
      _pipe_short_reads(h)?
      _partial_writes(h, dir)?
    end

  fun _write_all_fd(fd: I32, data: String): ISize =>
    ifdef posix then
      var n: ISize = -1
      repeat
        n = @write(fd, data.cpointer(), data.size())
      until (n >= 0) or (not _StorageUtil.is_eintr()) end
      n
    else -1
    end

  fun _pipe_short_reads(h: pt.TestHelper) ? =>
    let asks: Array[USize] val = [100; 70_000]
    for ask in asks.values() do
      let fds = Array[I32].init(-1, 2)
      ifdef posix then
        if @pipe(fds.cpointer()) != 0 then
          h.fail("pipe failed")
          continue
        end
      end
      let rfd = _OwnedFD._create(fds(0)?)
      let wfd = _OwnedFD._create(fds(1)?)
      let inp = _FileImageInput(rfd)
      let head = "0123456789"
      let tail = "ABCDEFGHIJ"
      h.assert_eq[ISize](head.size().isize(), _write_all_fd(wfd.fd(), head))
      let first = inp.read(3)
      h.assert_true(inp.errno() is files.FileOK)
      h.assert_eq[String]("012", String.from_array(consume first))
      h.assert_eq[ISize](tail.size().isize(), _write_all_fd(wfd.fd(), tail))
      wfd.dispose()
      let combined = inp.read(ask)
      h.assert_true(inp.errno() is files.FileOK)
      h.assert_eq[String](
        "3456789ABCDEFGHIJ", String.from_array(consume combined))
      h.assert_eq[USize](0, inp.read(1).size())
      h.assert_true(inp.errno() is files.FileEOF)
      inp.dispose()
    end

  fun _partial_writes(h: pt.TestHelper, dir: files.FilePath) ? =>
    // _flush_buf partial write -> completion, then second flush is a no-op.
    let f1 = files.FilePath.from(dir, "partial-flush-ok", dir.caps)?
    let fd1 = _OpenTestFD(f1, true, true) as _OwnedFD
    let w1 = _ScriptedRawWriter(fd1, [5; 1; 7; 100])
    let out1 = _FileImageOutput(fd1, f1.caps, w1)
    let payload1 = "0123456789abcdefXYZ!"
    h.assert_true(out1.writev([as ByteSeq: payload1]))
    h.assert_true(out1.flush() is None)
    h.assert_eq[USize](4, w1.calls)
    h.assert_true(out1.flush() is None)
    h.assert_eq[USize](4, w1.calls)
    h.assert_true(out1.sync_and_close() is None)
    out1.dispose()
    h.assert_eq[String](payload1, String.from_array(_ReadAllBytes(f1)?))
    f1.remove()

    // _write_seq multi-step partial writes for large String (with NUL) and
    // Array[U8] val chunks >= 65_536.
    let big_str =
      recover val
        let s = String(70_000)
        var i: USize = 0
        while i < 70_000 do
          s.push((i % 251).u8())
          i = i + 1
        end
        s
      end
    let big_arr = _PatternBytes(70_000, 0x41)
    let f2 = files.FilePath.from(dir, "partial-seq-ok", dir.caps)?
    let fd2 = _OpenTestFD(f2, true, true) as _OwnedFD
    let w2 =
      _ScriptedRawWriter(
        fd2, [10_000; 1; 25_000; 40_000; 15_000; 2; 30_000; 40_000])
    let out2 = _FileImageOutput(fd2, f2.caps, w2)
    h.assert_true(out2.writev([as ByteSeq: big_str; big_arr]))
    h.assert_eq[USize](8, w2.calls)
    h.assert_true(out2.sync_and_close() is None)
    out2.dispose()
    let got2 = _ReadAllBytes(f2)?
    h.assert_eq[USize](140_000, got2.size())
    h.assert_array_eq[U8](big_str.array(), got2.trim(0, 70_000))
    h.assert_array_eq[U8](big_arr, got2.trim(70_000))
    f2.remove()

    // Partial write followed by error (0, -1, and -2 for > rem) in both
    // _flush_buf and _write_seq.
    let bad_returns: Array[ISize] val = [0; -1; -2]
    for bad in bad_returns.values() do
      let ff =
        files.FilePath.from(dir, "partial-flush-err-" + bad.string(), dir.caps)?
      let fdf = _OpenTestFD(ff, true, true) as _OwnedFD
      let wf = _ScriptedRawWriter(fdf, [3; bad])
      let outf = _FileImageOutput(fdf, ff.caps, wf)
      try
        h.assert_true(outf.writev([as ByteSeq: "0123456789"]))
        h.assert_eq[String](
          "checkpoint / storage / write failed", outf.flush() as String)
        h.assert_false(outf.writev([as ByteSeq: "more"]))
        h.assert_eq[String](
          "checkpoint / storage / write failed", outf.flush() as String)
      else error
      then
        outf.dispose()
      end
      ff.remove()

      let fs =
        files.FilePath.from(dir, "partial-seq-err-" + bad.string(), dir.caps)?
      let fds_err = _OpenTestFD(fs, true, true) as _OwnedFD
      let ws = _ScriptedRawWriter(fds_err, [10_000; bad])
      let outs = _FileImageOutput(fds_err, fs.caps, ws)
      try
        h.assert_false(outs.writev([as ByteSeq: big_str]))
        h.assert_eq[String](
          "checkpoint / storage / write failed", outs.flush() as String)
      else error
      then
        outs.dispose()
      end
      fs.remove()
    end

  fun _large_entry_roundtrip(h: pt.TestHelper, dir: files.FilePath) ? =>
    let max_val = _PatternBytes(_Limits.bytes(), 0x2B)
    let max_key: String val = "k".repeat_str(_Limits.bytes())
    let input = TCPSourceConfig[String].u32_be(_Word, "::1", 0)
    let output = TCPSinkConfig[String](_Text, "::1", 1)
    let app =
      Fitzroy.source[String]("S", input)
        .key_by(_StorageKey)
        .to[String, _Counter](
          _NamedCount("MaxCount")
          where max_keys = 4,
          state_codec = _MaxValueCodec(max_val))
        .to_sink(output)
    let spec = app._checkpoint_spec("MaxStorage", "1") as _CheckpointSpec
    let sub = files.FilePath.from(dir, "large-store", dir.caps)?
    h.assert_true(sub.mkdir())
    let store = _Storage.open(sub) as _CheckpointStore
    try
      let d: _Driver = spec.bind()
      h.assert_eq[String]("1", _StorageHelper._drive_one(d, max_key)?)
      let snap = store.snapshot(d, 1, 1) as _StoreSnapshot
      _FinishStoreSnap(h, snap)?
      let rest = store.restore(spec, 1, 1) as _StoreRestore
      (let rd_iso, _) = _FinishStoreRestore(h, rest)?
      let rd: _Driver = consume rd_iso
      h.assert_eq[U64](1, rd.completed())
      h.assert_eq[USize](1, rd._slot_size(0)?)
      h.assert_eq[String]("2", _StorageHelper._drive_one(rd, max_key)?)
    else error
    then
      store.dispose()
    end

  fun _chunk_property(h: pt.TestHelper, dir: files.FilePath) ? =>
    let payload = _PatternBytes(140_000, 0x19)
    let fpath = files.FilePath.from(dir, "prop-io", dir.caps)?
    h.for_all[U64](recover pt.Generators.u64() end)(
      {(seed, check) =>
        try
          let out = _OpenTestOut(fpath)?
          var state = seed
          var pos: USize = 0
          while pos < payload.size() do
            state = (state * 6_364_136_223_846_793_005) + 1
            let chunks = ((state >> 32).usize() % 4) + 1
            let batch = recover trn Array[ByteSeq](chunks) end
            var c: USize = 0
            while (c < chunks) and (pos < payload.size()) do
              if (c == 1) and (((state >> 20) and 7) == 0) then
                batch.push("")
              end
              state = (state * 6_364_136_223_846_793_005) + 1
              let span: USize =
                if ((state >> 28) and 7) == 0 then
                  65_535 + ((state >> 16).usize() % 4)
                else
                  ((state >> 16).usize() % 20_000) + 1
                end
              let stop = (pos + span).min(payload.size())
              let slice: Array[U8] val = payload.trim(pos, stop)
              if (c and 1) == 0 then
                batch.push(String.from_array(slice))
              else
                batch.push(slice)
              end
              pos = stop
              c = c + 1
            end
            check.assert_true(out.writev(consume batch))
          end
          if (seed and 7) == 0 then
            check.assert_true(out.sync_and_close() is None)
          else
            check.assert_true(out.flush() is None)
            out.dispose()
          end

          let inp = _OpenTestIn(fpath)?
          let got = recover iso Array[U8](payload.size()) end
          while got.size() < payload.size() do
            state = (state * 6_364_136_223_846_793_005) + 1
            let ask: USize =
              if ((state >> 28) and 7) == 0 then
                65_535 + ((state >> 16).usize() % 4)
              else
                ((state >> 16).usize() % 30_000) + 1
              end
            let part: Array[U8] val = inp.read(ask)
            check.assert_true(inp.errno() is files.FileOK)
            check.assert_true(part.size() > 0)
            check.assert_true(part.size() <= ask)
            check.assert_true((got.size() + part.size()) <= payload.size())
            got.copy_from(part, 0, got.size(), part.size())
          end
          let eof = inp.read(1)
          check.assert_eq[USize](0, eof.size())
          check.assert_true(inp.errno() is files.FileEOF)
          check.assert_array_eq[U8](payload, consume got)
          inp.dispose()
        else
          check.fail("chunk property failed")
        end
      })?

class \nodoc\ iso _TestStorageFailures is pt.UnitTest
  fun name(): String => "storage/exclusivity-and-failures"

  fun apply(h: pt.TestHelper) ? =>
    let auth = files.FileAuth(h.env.root)
    let prefix =
      ifdef posix then "/tmp/fitzroy-storage-fail-"
      else "fitzroy-storage-fail-"
      end
    let root = files.FilePath.mkdtemp(auth, prefix)?
    try
      _exclusivity_and_stale_pending(h, root)?
      _busy_and_dispose(h, root)?
      _driver_and_budget_rejections(h, root)?
      _caps_rejection(h, root)?
      _special_files(h, root)?
      _commit_hooks(h, root)?
      _corrupt_and_terminal(h, root)?
      ifdef linux then
        _linux_device_errors(h, auth, root)?
      end
    else error
    then
      h.assert_true(root.remove())
    end

  fun _exclusivity_and_stale_pending(
    h: pt.TestHelper,
    root: files.FilePath)
    ?
  =>
    let spec = _StorageTestSpec()?
    let dir = _SubDir(h, root, "excl")?

    let lock_path = files.FilePath.from(dir, "lock", dir.caps)?
    let lf: files.File = files.CreateFile(lock_path) as files.File
    h.assert_true(lf.chmod(files.FileMode))
    lf.dispose()
    ifdef posix then
      h.assert_ne[U32](0x180, files.FileInfo(lock_path)?.mode.u32())
    end

    let s1 = _Storage.open(dir) as _CheckpointStore
    ifdef posix then
      h.assert_eq[U32](0x180, files.FileInfo(lock_path)?.mode.u32())
      let lf2: files.File = files.OpenFile(lock_path) as files.File
      h.assert_true(lf2.chmod(files.FileMode))
      lf2.dispose()
      let widened = files.FileInfo(lock_path)?.mode.u32()
      h.assert_ne[U32](0x180, widened)
      h.assert_true(_Storage.open(dir) is _StoreLocked)
      h.assert_eq[U32](widened, files.FileInfo(lock_path)?.mode.u32())
    else
      h.assert_true(_Storage.open(dir) is _StoreLocked)
    end
    let d: _Driver = spec.bind()
    _StorageHelper._drive_one(d, "a")?
    _FinishStoreSnap(h, s1.snapshot(d) as _StoreSnapshot)?
    s1.dispose()

    let pending = files.FilePath.from(dir, "pending", dir.caps)?
    let pf: files.File = files.CreateFile(pending) as files.File
    h.assert_true(pf.write("stale-incomplete"))
    pf.dispose()
    h.assert_true(pending.exists())

    let s2 = _Storage.open(dir) as _CheckpointStore
    try
      h.assert_false(pending.exists())
      h.assert_true(s2.has_checkpoint() as Bool)
      (let rd_iso, _) =
        _FinishStoreRestore(h, s2.restore(spec) as _StoreRestore)?
      let rd: _Driver = consume rd_iso
      h.assert_eq[U64](1, rd.completed())
      h.assert_eq[String]("a=2", _StorageHelper._drive_one(rd, "a")?)

      let junk = _PatternBytes(4096, 0x41)
      let pf2: files.File = files.CreateFile(pending) as files.File
      h.assert_true(pf2.chmod(files.FileMode))
      h.assert_true(pf2.write(junk))
      pf2.dispose()
      _StorageHelper._drive_one(d, "b")?
      _FinishStoreSnap(h, s2.snapshot(d) as _StoreSnapshot)?
      let cur_path = files.FilePath.from(dir, "current", dir.caps)?
      ifdef posix then
        h.assert_eq[U32](0x180, files.FileInfo(cur_path)?.mode.u32())
      end
      _AssertRestoredPos(h, s2, spec, 2)?
    else error
    then
      s2.dispose()
    end

  fun _busy_and_dispose(h: pt.TestHelper, root: files.FilePath) ? =>
    let spec = _StorageTestSpec()?
    let dir = _SubDir(h, root, "busy")?
    let store = _Storage.open(dir) as _CheckpointStore
    let d: _Driver = spec.bind()
    _StorageHelper._drive_one(d, "a")?
    _StorageHelper._drive_one(d, "b")?
    _FinishStoreSnap(h, store.snapshot(d) as _StoreSnapshot)?

    _StorageHelper._drive_one(d, "c")?
    let snap = store.snapshot(d, 1, 1) as _StoreSnapshot
    h.assert_true(snap.step() is _StepProgress)
    h.assert_eq[String](
      "checkpoint / storage / store busy", store.has_checkpoint() as String)
    h.assert_eq[String](
      "checkpoint / storage / store busy", store.snapshot(d) as String)
    h.assert_eq[String](
      "checkpoint / storage / store busy", store.restore(spec) as String)
    h.assert_true(d.paused())

    store.dispose()
    h.assert_true(d.idle())
    h.assert_false(files.FilePath.from(dir, "pending", dir.caps)?.exists())
    h.assert_eq[String](
      "checkpoint / storage / store closed", store.has_checkpoint() as String)
    h.assert_eq[String](
      "checkpoint / storage / store closed", store.snapshot(d) as String)
    h.assert_eq[String](
      "checkpoint / storage / store closed", store.restore(spec) as String)
    h.assert_eq[String](
      "checkpoint / write / snapshot aborted", snap.step() as String)

    let store2 = _Storage.open(dir) as _CheckpointStore
    let rest = store2.restore(spec, 1, 1) as _StoreRestore
    h.assert_true(rest.step() is _StepProgress)
    h.assert_eq[String](
      "checkpoint / storage / store busy", store2.has_checkpoint() as String)
    h.assert_eq[String](
      "checkpoint / storage / store busy", store2.snapshot(d) as String)
    h.assert_eq[String](
      "checkpoint / storage / store busy", store2.restore(spec) as String)
    store2.dispose()
    h.assert_eq[String](
      "checkpoint / read / restore aborted", rest.step() as String)

    let store3 = _Storage.open(dir) as _CheckpointStore
    try
      (let rd_iso, _) =
        _FinishStoreRestore(h, store3.restore(spec) as _StoreRestore)?
      let rd: _Driver = consume rd_iso
      h.assert_eq[U64](2, rd.completed())
    else error
    then
      store3.dispose()
    end

  fun _driver_and_budget_rejections(
    h: pt.TestHelper,
    root: files.FilePath)
    ?
  =>
    let spec = _StorageTestSpec()?
    let dir = _SubDir(h, root, "reject")?
    let pending = files.FilePath.from(dir, "pending", dir.caps)?
    let store = _Storage.open(dir) as _CheckpointStore
    try
      let d: _Driver = spec.bind()
      h.assert_eq[String](
        "checkpoint / write / invalid budget",
        store.snapshot(d, 0, 1) as String)
      h.assert_false(pending.exists())
      h.assert_eq[String](
        "checkpoint / write / invalid budget",
        store.snapshot(d, 1, 0) as String)
      h.assert_false(pending.exists())
      h.assert_eq[String](
        "checkpoint / read / invalid budget",
        store.restore(spec, 0, 1) as String)
      h.assert_eq[String](
        "checkpoint / read / invalid budget",
        store.restore(spec, 1, 0) as String)

      h.assert_true(d.start("x".array()) is None)
      h.assert_true(store.snapshot(d) is _DriverBusy)
      h.assert_false(pending.exists())
      h.assert_true(d.resume() isnt None)
      h.assert_true(store.snapshot(d) is _DriverBusy)
      h.assert_false(pending.exists())
      h.assert_true(d.written())
      h.assert_true(d.resume() is None)
      h.assert_true(d.idle())

      let p = d.pause() as _DriverPause
      h.assert_eq[String](
        "checkpoint / write / driver already paused",
        store.snapshot(d) as String)
      h.assert_false(pending.exists())
      h.assert_true(d.unpause(p))

      let prep =
        _Checkpoint._prepare_snapshot(d, 4, 65_536) as _PreparedSnapshot
      prep.cancel()
      prep.cancel()
      h.assert_true(d.idle())
      let sink_path = files.FilePath.from(dir, "prep-check", dir.caps)?
      let sout = _OpenTestOut(sink_path)?
      try
        h.assert_eq[String](
          "checkpoint / write / snapshot cancelled",
          prep._start(sout where auto_unpause = false) as String)
        let prep2 =
          _Checkpoint._prepare_snapshot(d, 4, 65_536) as _PreparedSnapshot
        let raw_snap =
          prep2._start(sout where auto_unpause = false) as _Snapshot
        prep2.cancel()
        h.assert_true(d.paused())
        h.assert_eq[String](
          "checkpoint / write / snapshot already started",
          prep2._start(sout where auto_unpause = false) as String)
        h.assert_true(raw_snap.step() is _StepDone)
        h.assert_true(d.paused())
        h.assert_eq[String](
          "checkpoint / write / snapshot already finished",
          raw_snap.step() as String)
        h.assert_true(raw_snap._release_pause() is None)
        h.assert_true(d.idle())

        let prep_closed =
          _Checkpoint._prepare_snapshot(d, 4, 65_536) as _PreparedSnapshot
        h.assert_eq[String]("checkpoint / incomplete", d.close() as String)
        h.assert_eq[String](
          "checkpoint / write / driver not paused",
          prep_closed._start(sout where auto_unpause = false) as String)
      else error
      then
        sout.dispose()
      end
      sink_path.remove()

      h.assert_eq[String](
        "checkpoint / write / driver stopped",
        store.snapshot(d) as String)
      h.assert_false(pending.exists())
    else error
    then
      store.dispose()
    end

  fun _caps_rejection(h: pt.TestHelper, root: files.FilePath) ? =>
    let spec = _StorageTestSpec()?
    let dir = _SubDir(h, root, "caps")?
    let required: Array[_StorageCap] val =
      [ files.FileLookup; files.FileRead; files.FileWrite; files.FileCreate
        files.FileRemove; files.FileRename; files.FileStat; files.FileSync
        files.FileChmod ]
    for missing in required.values() do
      let caps = recover trn files.FileCaps end
      for cap in required.values() do
        if cap isnt missing then caps.set(cap) end
      end
      let restricted = files.FilePath.from(dir, ".", consume caps)?
      match \exhaustive\ _Storage.open(restricted)
      | let err: String =>
        h.assert_eq[String](
          "checkpoint / storage / missing file capabilities", err)
      | let leaked: _CheckpointStore =>
        leaked.dispose()
        h.fail("opened store despite missing capability")
      | _StoreLocked =>
        h.fail("unexpected lock error in caps test")
      end
    end

    let no_sync =
      recover trn files.FileCaps .> all() .> unset(files.FileSync) end
    let no_sync_dir = files.FilePath.from(dir, ".", consume no_sync)?
    let dfd = _StorageUtil.open_dir_fd(no_sync_dir) as _OwnedFD
    try
      h.assert_eq[String](
        "checkpoint / storage / directory sync failed",
        _StorageUtil.sync_directory(dfd, no_sync_dir.caps) as String)
    else error
    then
      dfd.dispose()
    end
    let no_sync_file =
      files.FilePath.from(no_sync_dir, "nosync", no_sync_dir.caps)?
    let nsfd = _OpenTestFD(no_sync_file, true, true) as _OwnedFD
    let nsout = _FileImageOutput(nsfd, no_sync_file.caps)
    try
      h.assert_eq[String](
        "checkpoint / storage / sync failed", nsout.sync_and_close() as String)
    else error
    then
      nsout.dispose()
    end
    no_sync_file.remove()

    let no_write =
      recover trn files.FileCaps .> all() .> unset(files.FileWrite) end
    let no_write_file = files.FilePath.from(dir, "nowrite", dir.caps)?
    let nwfd = _OpenTestFD(no_write_file, true, true) as _OwnedFD
    let nwout = _FileImageOutput(nwfd, consume no_write)
    try
      h.assert_false(nwout.writev([as ByteSeq: "x"]))
      h.assert_eq[String](
        "checkpoint / storage / write failed", nwout.flush() as String)
    else error
    then
      nwout.dispose()
    end
    no_write_file.remove()

    let exact = recover trn files.FileCaps end
    for cap in required.values() do exact.set(cap) end
    let exact_path = files.FilePath.from(dir, ".", consume exact)?
    let store = _Storage.open(exact_path) as _CheckpointStore
    try
      let d: _Driver = spec.bind()
      _StorageHelper._drive_one(d, "a")?
      _FinishStoreSnap(h, store.snapshot(d) as _StoreSnapshot)?
      h.assert_true(store.has_checkpoint() as Bool)
      _AssertRestoredPos(h, store, spec, 1)?
    else error
    then
      store.dispose()
    end

  fun _special_files(h: pt.TestHelper, root: files.FilePath) ? =>
    let spec = _StorageTestSpec()?
    let not_dir = files.FilePath.from(root, "plain-file", root.caps)?
    let nf: files.File = files.CreateFile(not_dir) as files.File
    nf.dispose()
    h.assert_eq[String](
      "checkpoint / storage / invalid checkpoint directory",
      _Storage.open(not_dir) as String)

    let missing_dir = files.FilePath.from(root, "does-not-exist", root.caps)?
    h.assert_eq[String](
      "checkpoint / storage / invalid checkpoint directory",
      _Storage.open(missing_dir) as String)

    ifdef posix then
      let real_dir = _SubDir(h, root, "real-dir")?
      let target = files.FilePath.from(root, "target-file", root.caps)?
      let tf: files.File = files.CreateFile(target) as files.File
      tf.dispose()
      let broken = files.FilePath.from(root, "missing-target", root.caps)?

      let sym_dir = files.FilePath.from(root, "sym-dir", root.caps)?
      h.assert_eq[I32](
        0, @symlink(real_dir.path.cstring(), sym_dir.path.cstring()))
      h.assert_eq[String](
        "checkpoint / storage / invalid checkpoint directory",
        _Storage.open(sym_dir) as String)
      h.assert_eq[String](
        "checkpoint / storage / invalid checkpoint directory",
        _StorageUtil.open_dir_fd(sym_dir) as String)
      h.assert_eq[I32](0, @unlink(sym_dir.path.cstring()))

      let flag_dir = _SubDir(h, root, "flag-check")?
      let existing = files.FilePath.from(flag_dir, "existing", flag_dir.caps)?
      _WriteAllBytes(existing, "keep".array())?
      let sym_ro = files.FilePath.from(flag_dir, "sym-ro", flag_dir.caps)?
      h.assert_eq[I32](
        0, @symlink(target.path.cstring(), sym_ro.path.cstring()))
      let fifo_ro = files.FilePath.from(flag_dir, "fifo-ro", flag_dir.caps)?
      h.assert_eq[I32](0, @mkfifo(fifo_ro.path.cstring(), U32(0x180)))
      let fdir = files.Directory(flag_dir)?
      let fdfd = _StorageUtil.open_dir_fd(flag_dir) as _OwnedFD
      try
        h.assert_eq[String](
          "checkpoint / storage / create failed",
          _StorageUtil.open_private_create(fdir, fdfd, "existing") as String)
        h.assert_eq[String]("keep", String.from_array(_ReadAllBytes(existing)?))
        h.assert_eq[String](
          "checkpoint / storage / invalid checkpoint file",
          _StorageUtil.open_readonly(fdir, fdfd, "sym-ro") as String)
        let fifo_fd =
          _StorageUtil.open_readonly(fdir, fdfd, "fifo-ro") as _OwnedFD
        fifo_fd.dispose()
      else error
      then
        fdfd.dispose()
        fdir.dispose()
      end
      h.assert_eq[I32](0, @unlink(fifo_ro.path.cstring()))
      h.assert_eq[I32](0, @unlink(sym_ro.path.cstring()))

      let cases: Array[(String, String)] val =
        [ ("lock", "checkpoint / storage / invalid lock file")
          ("pending", "checkpoint / storage / invalid pending file")
          ("current", "checkpoint / storage / invalid checkpoint file") ]
      for (entry, expected_err) in cases.values() do
        let d_sym = _SubDir(h, root, "sym-" + entry)?
        let p_sym = files.FilePath.from(d_sym, entry, d_sym.caps)?
        h.assert_eq[I32](
          0, @symlink(target.path.cstring(), p_sym.path.cstring()))
        _AssertStorageOpenErr(h, d_sym, expected_err)
        h.assert_eq[I32](0, @unlink(p_sym.path.cstring()))

        let d_brk = _SubDir(h, root, "brk-" + entry)?
        let p_brk = files.FilePath.from(d_brk, entry, d_brk.caps)?
        h.assert_eq[I32](
          0, @symlink(broken.path.cstring(), p_brk.path.cstring()))
        _AssertStorageOpenErr(h, d_brk, expected_err)
        h.assert_eq[I32](0, @unlink(p_brk.path.cstring()))

        let d_fifo = _SubDir(h, root, "fifo-" + entry)?
        let p_fifo = files.FilePath.from(d_fifo, entry, d_fifo.caps)?
        h.assert_eq[I32](0, @mkfifo(p_fifo.path.cstring(), U32(0x180)))
        _AssertStorageOpenErr(h, d_fifo, expected_err)
        h.assert_eq[I32](0, @unlink(p_fifo.path.cstring()))

        let d_sub = _SubDir(h, root, "sub-" + entry)?
        let p_sub = files.FilePath.from(d_sub, entry, d_sub.caps)?
        h.assert_true(p_sub.mkdir())
        _AssertStorageOpenErr(h, d_sub, expected_err)
        h.assert_true(p_sub.exists())
        p_sub.remove()
        let ok_store = _Storage.open(d_sub) as _CheckpointStore
        ok_store.dispose()
      end

      let live = _SubDir(h, root, "live-special")?
      let store = _Storage.open(live) as _CheckpointStore
      try
        let d: _Driver = spec.bind()
        let p_pending = files.FilePath.from(live, "pending", live.caps)?
        h.assert_eq[I32](
          0, @symlink(target.path.cstring(), p_pending.path.cstring()))
        h.assert_eq[String](
          "checkpoint / storage / invalid pending file",
          store.snapshot(d) as String)
        h.assert_true(d.idle())
        p_pending.remove()

        h.assert_true(p_pending.mkdir())
        h.assert_eq[String](
          "checkpoint / storage / invalid pending file",
          store.snapshot(d) as String)
        h.assert_true(p_pending.exists())
        p_pending.remove()

        let p_cur = files.FilePath.from(live, "current", live.caps)?
        h.assert_eq[I32](
          0, @symlink(target.path.cstring(), p_cur.path.cstring()))
        h.assert_eq[String](
          "checkpoint / storage / invalid checkpoint file",
          store.has_checkpoint() as String)
        h.assert_eq[String](
          "checkpoint / storage / invalid checkpoint file",
          store.restore(spec) as String)
        p_cur.remove()

        h.assert_eq[I32](0, @mkfifo(p_cur.path.cstring(), U32(0x180)))
        h.assert_eq[String](
          "checkpoint / storage / invalid checkpoint file",
          store.restore(spec) as String)
        p_cur.remove()
      else error
      then
        store.dispose()
      end
    end

  fun _commit_hooks(h: pt.TestHelper, root: files.FilePath) ? =>
    let spec = _StorageTestSpec()?
    let dir = _SubDir(h, root, "hooks")?
    let pending = files.FilePath.from(dir, "pending", dir.caps)?
    let store = _Storage.open(dir) as _CheckpointStore
    try
      let d: _Driver = spec.bind()
      _StorageHelper._drive_one(d, "a")?
      _FinishStoreSnap(h, store.snapshot(d) as _StoreSnapshot)?

      _StorageHelper._drive_one(d, "a")?
      let hw = _ScriptedStoreOps(store, d, pending, "after_write")
      let sw = store.snapshot(d where ops = hw) as _StoreSnapshot
      h.assert_eq[String]("injected after_write", _RunStoreSnapErr(h, sw)?)
      h.assert_true(hw.paused_at_write)
      h.assert_true(hw.pending_size_at_write > 0)
      h.assert_true(d.idle())
      h.assert_false(pending.exists())
      _AssertRestoredPos(h, store, spec, 1)?

      let d_close_write: _Driver = spec.bind()
      _StorageHelper._drive_one(d_close_write, "a")?
      _StorageHelper._drive_one(d_close_write, "a")?
      let hcw = _CloseDriverOps(d_close_write, "after_write")
      let scw =
        store.snapshot(d_close_write where ops = hcw) as _StoreSnapshot
      h.assert_eq[String](
        "checkpoint / write / driver not paused", _RunStoreSnapErr(h, scw)?)
      h.assert_false(hcw.sync_called)
      h.assert_false(pending.exists())
      _AssertRestoredPos(h, store, spec, 1)?

      let hs = _ScriptedStoreOps(store, d, pending, "after_sync")
      let ss = store.snapshot(d where ops = hs) as _StoreSnapshot
      h.assert_eq[String]("injected after_sync", _RunStoreSnapErr(h, ss)?)
      h.assert_true(hs.paused_at_write)
      h.assert_true(hs.paused_at_sync)
      h.assert_true(d.idle())
      h.assert_false(pending.exists())
      _AssertRestoredPos(h, store, spec, 1)?

      let d_close_sync: _Driver = spec.bind()
      _StorageHelper._drive_one(d_close_sync, "a")?
      _StorageHelper._drive_one(d_close_sync, "a")?
      let hcs = _CloseDriverOps(d_close_sync, "after_sync")
      let scs = store.snapshot(d_close_sync where ops = hcs) as _StoreSnapshot
      h.assert_eq[String](
        "checkpoint / write / driver not paused", _RunStoreSnapErr(h, scs)?)
      h.assert_false(pending.exists())
      _AssertRestoredPos(h, store, spec, 1)?

      let hr = _ScriptedStoreOps(store, d, pending, "after_rename")
      let sr = store.snapshot(d where ops = hr) as _StoreSnapshot
      h.assert_eq[String]("injected after_rename", _RunStoreSnapErr(h, sr)?)
      h.assert_true(hr.paused_at_rename)
      h.assert_true(d.idle())
      _AssertRestoredPos(h, store, spec, 2)?

      _StorageHelper._drive_one(d, "a")?
      let hp = _ScriptedStoreOps(store, d, pending, "after_publish")
      let sp = store.snapshot(d where ops = hp) as _StoreSnapshot
      h.assert_eq[String]("injected after_publish", _RunStoreSnapErr(h, sp)?)
      h.assert_true(hp.idle_at_publish)
      h.assert_true(hp.has_cp_at_publish)
      h.assert_true(d.idle())
      h.assert_eq[String]("injected after_publish", sp.step() as String)
      _AssertRestoredPos(h, store, spec, 3)?

      let d_close_ren: _Driver = spec.bind()
      var k: USize = 0
      while k < 4 do
        _StorageHelper._drive_one(d_close_ren, "a")?
        k = k + 1
      end
      let hcr = _CloseDriverOps(d_close_ren, "after_rename")
      let scr = store.snapshot(d_close_ren where ops = hcr) as _StoreSnapshot
      h.assert_eq[String](
        "checkpoint / write / driver not paused", _RunStoreSnapErr(h, scr)?)
      h.assert_false(hcr.publish_called)
      _AssertRestoredPos(h, store, spec, 4)?

      let fail_spec = _FailingEncodeSpec()?
      let df: _Driver = fail_spec.bind()
      _StorageHelper._drive_one(df, "k1")?
      _StorageHelper._drive_one(df, "k2")?
      let mid_snap = store.snapshot(df, 1, 1) as _StoreSnapshot
      h.assert_true(mid_snap.step() is _StepProgress)
      let mid_err = _RunStoreSnapErr(h, mid_snap)?
      h.assert_true(mid_err.contains("state encode failed"))
      h.assert_eq[String](mid_err, mid_snap.step() as String)
      h.assert_false(pending.exists())
      h.assert_true(df.idle())
      h.assert_true(store.has_checkpoint() as Bool)
      _AssertRestoredPos(h, store, spec, 4)?

      _StorageHelper._drive_one(d, "b")?
      _StorageHelper._drive_one(d, "b")?
      let restart_ops = _ReentrantRestartOps(store, d, None)
      let s_re = store.snapshot(d where ops = restart_ops) as _StoreSnapshot
      restart_ops.attach(s_re)
      h.assert_eq[String](
        "checkpoint / write / snapshot aborted", _RunStoreSnapErr(h, s_re)?)
      h.assert_eq[String](
        "checkpoint / write / snapshot aborted", s_re.step() as String)
      h.assert_true(pending.exists())
      let s_next = restart_ops.second as _StoreSnapshot
      _FinishStoreSnap(h, s_next)?
      (let rd5_iso, _) =
        _FinishStoreRestore(h, store.restore(spec) as _StoreRestore)?
      let rd5: _Driver = consume rd5_iso
      h.assert_eq[U64](5, rd5.completed())
      h.assert_eq[String]("b=3", _StorageHelper._drive_one(rd5, "b")?)

      _StorageHelper._drive_one(d, "b")?
      let restart_err_ops = _ReentrantRestartOps(store, d, "hook error")
      let s_re2 =
        store.snapshot(d where ops = restart_err_ops) as _StoreSnapshot
      restart_err_ops.attach(s_re2)
      h.assert_eq[String](
        "checkpoint / write / snapshot aborted", _RunStoreSnapErr(h, s_re2)?)
      h.assert_eq[String](
        "checkpoint / write / snapshot aborted", s_re2.step() as String)
      h.assert_true(pending.exists())
      _FinishStoreSnap(h, restart_err_ops.second as _StoreSnapshot)?
      _AssertRestoredPos(h, store, spec, 6)?

      _StorageHelper._drive_one(d, "b")?
      let step_ops = _ReentrantStepOps
      let s_step = store.snapshot(d where ops = step_ops) as _StoreSnapshot
      step_ops.attach(s_step)
      _FinishStoreSnap(h, s_step)?
      h.assert_eq[String](
        "checkpoint / write / snapshot publish in progress",
        step_ops.write_result as String)
      h.assert_eq[String](
        "checkpoint / write / snapshot publish in progress",
        step_ops.rename_result as String)
      h.assert_eq[String](
        "checkpoint / write / snapshot publish in progress",
        step_ops.publish_result as String)
      h.assert_true(d.idle())
      _AssertRestoredPos(h, store, spec, 7)?

      let abort_w_ops = _ReentrantAbortOps("after_write")
      let s_aw = store.snapshot(d where ops = abort_w_ops) as _StoreSnapshot
      abort_w_ops.attach(s_aw)
      h.assert_eq[String](
        "checkpoint / write / snapshot aborted", _RunStoreSnapErr(h, s_aw)?)
      h.assert_false(pending.exists())
      h.assert_true(d.idle())
      h.assert_true(store.has_checkpoint() as Bool)
      _AssertRestoredPos(h, store, spec, 7)?

      let abort_s_ops = _ReentrantAbortOps("after_sync")
      let s_as = store.snapshot(d where ops = abort_s_ops) as _StoreSnapshot
      abort_s_ops.attach(s_as)
      h.assert_eq[String](
        "checkpoint / write / snapshot aborted", _RunStoreSnapErr(h, s_as)?)
      h.assert_false(pending.exists())
      h.assert_true(d.idle())
      h.assert_true(store.has_checkpoint() as Bool)
      _AssertRestoredPos(h, store, spec, 7)?

      let abort_p_ops = _ReentrantAbortOps("after_publish")
      let s_ap = store.snapshot(d where ops = abort_p_ops) as _StoreSnapshot
      abort_p_ops.attach(s_ap)
      h.assert_eq[String](
        "checkpoint / write / snapshot aborted", _RunStoreSnapErr(h, s_ap)?)
      h.assert_eq[String](
        "checkpoint / write / snapshot aborted", s_ap.step() as String)
      h.assert_true(d.idle())
      _AssertRestoredPos(h, store, spec, 7)?

      let abort_pe_ops = _ReentrantAbortOps("after_publish", "hook error")
      let s_ape = store.snapshot(d where ops = abort_pe_ops) as _StoreSnapshot
      abort_pe_ops.attach(s_ape)
      h.assert_eq[String](
        "checkpoint / write / snapshot aborted", _RunStoreSnapErr(h, s_ape)?)
      h.assert_eq[String](
        "checkpoint / write / snapshot aborted", s_ape.step() as String)
      h.assert_true(d.idle())
      _AssertRestoredPos(h, store, spec, 7)?

      let unlink_ops = _UnlinkPendingOps(pending)
      let s_ren = store.snapshot(d where ops = unlink_ops) as _StoreSnapshot
      h.assert_eq[String](
        "checkpoint / storage / rename failed", _RunStoreSnapErr(h, s_ren)?)
      h.assert_false(pending.exists())
      h.assert_true(d.idle())
      h.assert_true(store.has_checkpoint() as Bool)
      _AssertRestoredPos(h, store, spec, 7)?

      let pre_hooks: Array[String] val = ["after_write"; "after_sync"]
      for hook_name in pre_hooks.values() do
        let pdir = _SubDir(h, root, "reentrant-dispose-" + hook_name)?
        let ppend = files.FilePath.from(pdir, "pending", pdir.caps)?
        let pstore = _Storage.open(pdir) as _CheckpointStore
        try
          let pops = _ReentrantDisposeOps(pstore, hook_name, None)
          let psnap = pstore.snapshot(d where ops = pops) as _StoreSnapshot
          h.assert_eq[String](
            "checkpoint / write / snapshot aborted",
            _RunStoreSnapErr(h, psnap)?)
          h.assert_eq[String](
            "checkpoint / write / snapshot aborted", psnap.step() as String)
          h.assert_false(ppend.exists())
          h.assert_true(d.idle())
        else error
        then
          pstore.dispose()
        end
      end

      let re_disp_dir = _SubDir(h, root, "reentrant-dispose")?
      let rd_store = _Storage.open(re_disp_dir) as _CheckpointStore
      try
        let rd_ops = _ReentrantDisposeOps(rd_store, "after_rename", None)
        let s_disp = rd_store.snapshot(d where ops = rd_ops) as _StoreSnapshot
        h.assert_eq[String](
          "checkpoint / write / snapshot aborted",
          _RunStoreSnapErr(h, s_disp)?)
        h.assert_eq[String](
          "checkpoint / write / snapshot aborted", s_disp.step() as String)
        h.assert_true(d.idle())
      else error
      then
        rd_store.dispose()
      end
      let rd_reopen = _Storage.open(re_disp_dir) as _CheckpointStore
      try _AssertRestoredPos(h, rd_reopen, spec, 7)?
      else error
      then rd_reopen.dispose()
      end

      let re_disp_err_dir = _SubDir(h, root, "reentrant-dispose-err")?
      let rd_store2 = _Storage.open(re_disp_err_dir) as _CheckpointStore
      try
        let rd_ops2 =
          _ReentrantDisposeOps(rd_store2, "after_rename", "hook error")
        let s_disp2 =
          rd_store2.snapshot(d where ops = rd_ops2) as _StoreSnapshot
        h.assert_eq[String](
          "checkpoint / write / snapshot aborted",
          _RunStoreSnapErr(h, s_disp2)?)
        h.assert_eq[String](
          "checkpoint / write / snapshot aborted", s_disp2.step() as String)
        h.assert_true(d.idle())
      else error
      then
        rd_store2.dispose()
      end
      let rd_reopen2 = _Storage.open(re_disp_err_dir) as _CheckpointStore
      try _AssertRestoredPos(h, rd_reopen2, spec, 7)?
      else error
      then rd_reopen2.dispose()
      end
    else error
    then
      store.dispose()
    end

  fun _corrupt_and_terminal(h: pt.TestHelper, root: files.FilePath) ? =>
    let spec = _StorageTestSpec()?
    let other_spec = _FailingEncodeSpec()?
    let dir = _SubDir(h, root, "corrupt")?
    let cur = files.FilePath.from(dir, "current", dir.caps)?
    let store = _Storage.open(dir) as _CheckpointStore
    try
      let d: _Driver = spec.bind()
      _StorageHelper._drive_one(d, "alpha")?
      let snap = store.snapshot(d) as _StoreSnapshot
      _FinishStoreSnap(h, snap)?
      h.assert_eq[String](
        "checkpoint / write / snapshot already finished",
        snap.step() as String)
      snap.abort()
      h.assert_eq[String](
        "checkpoint / write / snapshot already finished",
        snap.step() as String)

      let aborted_snap = store.snapshot(d) as _StoreSnapshot
      aborted_snap.abort()
      aborted_snap.abort()
      h.assert_eq[String](
        "checkpoint / write / snapshot aborted", aborted_snap.step() as String)
      h.assert_true(d.idle())

      let rest_ok = store.restore(spec) as _StoreRestore
      _FinishStoreRestore(h, rest_ok)?
      h.assert_eq[String](
        "checkpoint / read / restore already finished",
        rest_ok.step() as String)
      rest_ok.abort()
      h.assert_eq[String](
        "checkpoint / read / restore already finished",
        rest_ok.step() as String)

      let rest_ab = store.restore(spec) as _StoreRestore
      rest_ab.abort()
      rest_ab.abort()
      h.assert_eq[String](
        "checkpoint / read / restore aborted", rest_ab.step() as String)

      h.assert_eq[String](
        "checkpoint / read / incompatible checkpoint description",
        store.restore(other_spec) as String)
      h.assert_true(store.has_checkpoint() as Bool)

      let valid = _ReadAllBytes(cur)?
      h.assert_true(valid.size() > 40)

      _WriteAllBytes(cur, [])?
      h.assert_eq[String](
        "checkpoint / read / invalid checkpoint image",
        store.restore(spec) as String)
      h.assert_true(store.has_checkpoint() as Bool)

      _WriteAllBytes(cur, "BADMAGIC00000000".array())?
      h.assert_eq[String](
        "checkpoint / read / invalid checkpoint image",
        store.restore(spec) as String)
      h.assert_true(store.has_checkpoint() as Bool)

      _WriteAllBytes(cur, valid.trim(0, valid.size() - 10))?
      _AssertRestoreCorrupt(
        h, store, spec, "checkpoint / read / invalid checkpoint image")?

      let bad_body = recover trn Array[U8](valid.size()) end
      bad_body.copy_from(valid, 0, 0, valid.size())
      bad_body(valid.size() - 33)? = bad_body(valid.size() - 33)? xor 0xFF
      _WriteAllBytes(cur, consume bad_body)?
      _AssertRestoreCorrupt(
        h, store, spec, "checkpoint / read / invalid checkpoint image")?

      let bad_digest = recover trn Array[U8](valid.size()) end
      bad_digest.copy_from(valid, 0, 0, valid.size())
      bad_digest(valid.size() - 1)? = bad_digest(valid.size() - 1)? xor 0xFF
      _WriteAllBytes(cur, consume bad_digest)?
      _AssertRestoreCorrupt(
        h, store, spec, "checkpoint / read / invalid checkpoint image")?

      let trailing = recover trn Array[U8](valid.size() + 1) end
      trailing.copy_from(valid, 0, 0, valid.size())
      trailing.push(0x00)
      _WriteAllBytes(cur, consume trailing)?
      _AssertRestoreCorrupt(
        h, store, spec, "checkpoint / read / invalid checkpoint image")?

      _WriteAllBytes(cur, valid)?
      _AssertRestoredPos(h, store, spec, 1)?
    else error
    then
      store.dispose()
    end

  fun _linux_device_errors(
    h: pt.TestHelper,
    auth: files.FileAuth,
    root: files.FilePath)
    ?
  =>
    // On Linux, writing to /dev/full returns ENOSPC.
    let full_path = files.FilePath(auth, "/dev/full")
    let fd1 = _OpenTestFD(full_path, true) as _OwnedFD
    let out = _FileImageOutput(fd1, full_path.caps)
    try
      h.assert_true(out.writev([as ByteSeq: "hello"]))
      h.assert_eq[String](
        "checkpoint / storage / write failed", out.flush() as String)
      h.assert_false(out.writev([as ByteSeq: "more"]))
    else error
    then
      out.dispose()
    end

    let fd2 = _OpenTestFD(full_path, true) as _OwnedFD
    let out2 = _FileImageOutput(fd2, full_path.caps)
    try
      h.assert_false(out2.writev([as ByteSeq: _PatternBytes(70_000, 0x33)]))
      h.assert_eq[String](
        "checkpoint / storage / write failed", out2.flush() as String)
      h.assert_eq[String](
        "checkpoint / storage / sync failed", out2.sync_and_close() as String)
    else error
    then
      out2.dispose()
    end

    let fd3 = _OpenTestFD(full_path, true) as _OwnedFD
    let out3 = _FileImageOutput(fd3, full_path.caps)
    try
      h.assert_true(out3.writev([as ByteSeq: "hello"]))
      h.assert_false(out3.writev([as ByteSeq: _PatternBytes(70_000, 0x34)]))
      h.assert_eq[String](
        "checkpoint / storage / write failed", out3.flush() as String)
    else error
    then
      out3.dispose()
    end

    let fd4 = _OpenTestFD(full_path, true) as _OwnedFD
    let out4 = _FileImageOutput(fd4, full_path.caps)
    try
      h.assert_true(out4.writev([as ByteSeq: "hello"]))
      h.assert_eq[String](
        "checkpoint / storage / write failed", out4.sync_and_close() as String)
    else error
    then
      out4.dispose()
    end

    // On Linux, writes to /dev/null succeed and fsync returns EINVAL.
    let null_path = files.FilePath(auth, "/dev/null")
    let nfd = _OpenTestFD(null_path, true) as _OwnedFD
    let nout = _FileImageOutput(nfd, null_path.caps)
    try
      h.assert_true(nout.writev([as ByteSeq: "hello"]))
      h.assert_true(nout.flush() is None)
      h.assert_eq[String](
        "checkpoint / storage / sync failed", nout.sync_and_close() as String)
    else error
    then
      nout.dispose()
    end

    // On Linux, reading a directory descriptor returns EISDIR.
    let dfd1 = _StorageUtil.open_dir_fd(root) as _OwnedFD
    let inp1 = _FileImageInput(dfd1)
    let small = inp1.read(16)
    h.assert_eq[USize](0, small.size())
    h.assert_true(inp1.errno() is files.FileError)
    inp1.dispose()

    let dfd2 = _StorageUtil.open_dir_fd(root) as _OwnedFD
    let inp2 = _FileImageInput(dfd2)
    let large = inp2.read(65_536)
    h.assert_eq[USize](0, large.size())
    h.assert_true(inp2.errno() is files.FileError)
    inp2.dispose()

actor \nodoc\ _RemoveDir
  let _dir: files.FilePath

  new create(dir: files.FilePath) => _dir = dir

  be dispose() => _dir.remove()

primitive \nodoc\ _OpenTestFD
  fun apply(
    path: files.FilePath,
    writable: Bool,
    create_new: Bool = false)
    : (_OwnedFD | String)
  =>
    if writable then
      if (not path.caps(files.FileRead)) or (not path.caps(files.FileWrite)) or
        (create_new and (not path.caps(files.FileCreate)))
      then
        return "checkpoint / storage / missing file capabilities"
      end
    elseif not path.caps(files.FileRead) then
      return "checkpoint / storage / missing file capabilities"
    end
    ifdef posix then
      var flags =
        if writable then @ponyint_o_rdwr() else @ponyint_o_rdonly() end
      flags = flags or @ponyint_o_cloexec()
      if create_new then flags = flags or @ponyint_o_creat() end
      var fd: I32 = -1
      repeat
        fd = @open(path.path.cstring(), flags, _StorageUtil.private_mode())
      until (fd >= 0) or (not _StorageUtil.is_eintr()) end
      if fd < 0 then return "checkpoint / storage / open failed" end
      _OwnedFD._create(fd)
    else
      "checkpoint / storage / unsupported platform"
    end

primitive \nodoc\ _OpenTestOut
  fun apply(path: files.FilePath): _FileImageOutput ? =>
    path.remove()
    let fd = _OpenTestFD(path, true, true) as _OwnedFD
    _FileImageOutput(fd, path.caps)

primitive \nodoc\ _OpenTestIn
  fun apply(path: files.FilePath): _FileImageInput ? =>
    let fd = _OpenTestFD(path, false) as _OwnedFD
    _FileImageInput(fd)

primitive \nodoc\ _AssertStorageOpenErr
  fun apply(h: pt.TestHelper, dir: files.FilePath, expected: String) =>
    match \exhaustive\ _Storage.open(dir)
    | let err: String => h.assert_eq[String](expected, err)
    | let s: _CheckpointStore =>
      s.dispose()
      h.fail("expected open failure on " + dir.path)
    | _StoreLocked =>
      h.fail("unexpected lock error on " + dir.path)
    end

primitive \nodoc\ _SubDir
  fun apply(
    h: pt.TestHelper,
    root: files.FilePath,
    name: String)
    : files.FilePath ?
  =>
    let sub = files.FilePath.from(root, name, root.caps)?
    h.assert_true(sub.mkdir())
    sub

primitive \nodoc\ _PatternBytes
  fun apply(size: USize, seed: U8): Array[U8] val =>
    recover val
      let out = Array[U8](size)
      var i: USize = 0
      while i < size do
        out.push(((i * 31) + seed.usize()).u8())
        i = i + 1
      end
      out
    end

primitive \nodoc\ _FinishStoreSnap
  fun apply(h: pt.TestHelper, snap: _StoreSnapshot): USize ? =>
    var steps: USize = 0
    while steps < 512 do
      steps = steps + 1
      match \exhaustive\ snap.step()
      | _StepProgress => None
      | _StepDone => return steps
      | let err: String => h.fail(err); error
      end
    end
    h.fail("store snapshot did not finish")
    error

primitive \nodoc\ _RunStoreSnapErr
  fun apply(h: pt.TestHelper, snap: _StoreSnapshot): String ? =>
    var steps: USize = 0
    while steps < 512 do
      steps = steps + 1
      match \exhaustive\ snap.step()
      | _StepProgress => None
      | _StepDone => h.fail("expected snapshot failure"); error
      | let err: String => return err
      end
    end
    h.fail("store snapshot did not finish")
    error

primitive \nodoc\ _FinishStoreRestore
  fun apply(h: pt.TestHelper, rest: _StoreRestore): (_Driver iso^, USize) ? =>
    var steps: USize = 0
    while steps < 512 do
      steps = steps + 1
      match \exhaustive\ rest.step()
      | _StepProgress => None
      | let driver: _Driver iso => return (consume driver, steps)
      | let err: String => h.fail(err); error
      end
    end
    h.fail("store restore did not finish")
    error

primitive \nodoc\ _AssertRestoredPos
  fun apply(
    h: pt.TestHelper,
    store: _CheckpointStore,
    spec: _CheckpointSpec,
    expected: U64)
    ?
  =>
    let rest = store.restore(spec) as _StoreRestore
    (let d_iso, _) = _FinishStoreRestore(h, rest)?
    let d: _Driver = consume d_iso
    h.assert_eq[U64](expected, d.completed())

primitive \nodoc\ _AssertRestoreCorrupt
  fun apply(
    h: pt.TestHelper,
    store: _CheckpointStore,
    spec: _CheckpointSpec,
    expected_err: String)
    ?
  =>
    let rest = store.restore(spec, 1, 1) as _StoreRestore
    var failed = false
    var steps: USize = 0
    while steps < 512 do
      steps = steps + 1
      match \exhaustive\ rest.step()
      | _StepProgress => None
      | let _: _Driver iso =>
        h.fail("corrupt image unexpectedly restored")
        return
      | let err: String =>
        h.assert_eq[String](expected_err, err)
        failed = true
        h.assert_eq[String](err, rest.step() as String)
        break
      end
    end
    h.assert_true(failed)
    h.assert_true(store.has_checkpoint() as Bool)

primitive \nodoc\ _ReadAllBytes
  fun apply(path: files.FilePath): Array[U8] val ? =>
    let f: files.File = files.OpenFile(path) as files.File
    let bytes = f.read(f.size())
    let ok = f.errno() is files.FileOK
    f.dispose()
    if not ok then error end
    consume bytes

primitive \nodoc\ _WriteAllBytes
  fun apply(path: files.FilePath, data: Array[U8] val) ? =>
    let f: files.File = files.CreateFile(path) as files.File
    let ok =
      f.set_length(0) and f.write(data) and (f.errno() is files.FileOK)
    f.dispose()
    if not ok then error end

primitive \nodoc\ _StorageFailEncodeCodec is StateCodec[_Counter]
  fun schema(): String => "fail-encode/1"

  fun encode(state: _Counter box, writer: buffered.Writer)
    : Array[ByteSeq] val ?
  =>
    error

  fun decode(data: Array[U8] val): _Counter ? =>
    _CounterCodec.decode(data)?

primitive \nodoc\ _FailingEncodeSpec
  fun apply(): _CheckpointSpec ? =>
    let input = TCPSourceConfig[String].u32_be(_Word, "::1", 0)
    let output = TCPSinkConfig[String](_Text, "::1", 1)
    let app =
      Fitzroy.source[String]("Words", input)
        .key_by(_StorageKey)
        .to[String, _Counter](
          _WordTag where max_keys = 4, state_codec = _StorageFailEncodeCodec)
        .to_sink(output)
    match app._checkpoint_spec("FailEncode", "1")
    | let spec: _CheckpointSpec => spec
    else error
    end

class \nodoc\ _ScriptedStoreOps is _StoreOps
  let _store: _CheckpointStore
  let _driver: _Driver
  let _pending: files.FilePath
  let _fail_at: String
  var paused_at_write: Bool = false
  var pending_size_at_write: USize = 0
  var paused_at_sync: Bool = false
  var paused_at_rename: Bool = false
  var idle_at_publish: Bool = false
  var has_cp_at_publish: Bool = false

  new create(
    store: _CheckpointStore,
    driver: _Driver,
    pending: files.FilePath,
    fail_at: String)
  =>
    _store = store
    _driver = driver
    _pending = pending
    _fail_at = fail_at

  fun ref after_write(): (String | None) =>
    paused_at_write = _driver.paused()
    pending_size_at_write = try files.FileInfo(_pending)?.size else 0 end
    if _fail_at == "after_write" then "injected after_write" else None end

  fun ref after_sync(): (String | None) =>
    paused_at_sync = _driver.paused()
    if _fail_at == "after_sync" then "injected after_sync" else None end

  fun ref after_rename(): (String | None) =>
    paused_at_rename = _driver.paused()
    if _fail_at == "after_rename" then "injected after_rename" else None end

  fun ref after_publish(): (String | None) =>
    idle_at_publish = _driver.idle()
    has_cp_at_publish =
      match _store.has_checkpoint()
      | let b: Bool => b
      else false
      end
    if _fail_at == "after_publish" then "injected after_publish" else None end

class \nodoc\ _CloseDriverOps is _StoreOps
  let _driver: _Driver
  let _close_at: String
  var sync_called: Bool = false
  var publish_called: Bool = false

  new create(driver: _Driver, close_at: String) =>
    _driver = driver
    _close_at = close_at

  fun ref after_write(): (String | None) =>
    if _close_at == "after_write" then _driver.close() end
    None

  fun ref after_sync(): (String | None) =>
    sync_called = true
    if _close_at == "after_sync" then _driver.close() end
    None

  fun ref after_rename(): (String | None) =>
    if _close_at == "after_rename" then _driver.close() end
    None

  fun ref after_publish(): (String | None) =>
    publish_called = true
    None

class \nodoc\ _ReentrantRestartOps is _StoreOps
  let _store: _CheckpointStore
  let _driver: _Driver
  let _return_err: (String | None)
  var _first: (_StoreSnapshot | None) = None
  var second: (_StoreSnapshot | None) = None

  new create(
    store: _CheckpointStore,
    driver: _Driver,
    return_err: (String | None))
  =>
    _store = store
    _driver = driver
    _return_err = return_err

  fun ref attach(first: _StoreSnapshot) => _first = first

  fun ref after_write(): (String | None) =>
    match _first
    | let snap: _StoreSnapshot => snap.abort()
    end
    match _store.snapshot(_driver, 1, 1)
    | let next: _StoreSnapshot => second = next
    end
    _return_err

  fun ref after_sync(): (String | None) => None
  fun ref after_rename(): (String | None) => None
  fun ref after_publish(): (String | None) => None

class \nodoc\ _ReentrantDisposeOps is _StoreOps
  let _store: _CheckpointStore
  let _where: String
  let _return_err: (String | None)

  new create(
    store: _CheckpointStore,
    at: String,
    return_err: (String | None))
  =>
    _store = store
    _where = at
    _return_err = return_err

  fun ref after_write(): (String | None) =>
    if _where == "after_write" then
      _store.dispose()
      return _return_err
    end
    None

  fun ref after_sync(): (String | None) =>
    if _where == "after_sync" then
      _store.dispose()
      return _return_err
    end
    None

  fun ref after_rename(): (String | None) =>
    if _where == "after_rename" then
      _store.dispose()
      return _return_err
    end
    None

  fun ref after_publish(): (String | None) => None

class \nodoc\ _ReentrantStepOps is _StoreOps
  var _snap: (_StoreSnapshot | None) = None
  var write_result: (_StepProgress | _StepDone | String | None) = None
  var rename_result: (_StepProgress | _StepDone | String | None) = None
  var publish_result: (_StepProgress | _StepDone | String | None) = None

  new create() => None

  fun ref attach(snap: _StoreSnapshot) => _snap = snap

  fun ref after_write(): (String | None) =>
    match _snap
    | let snap: _StoreSnapshot => write_result = snap.step()
    end
    None

  fun ref after_sync(): (String | None) => None

  fun ref after_rename(): (String | None) =>
    match _snap
    | let snap: _StoreSnapshot => rename_result = snap.step()
    end
    None

  fun ref after_publish(): (String | None) =>
    match _snap
    | let snap: _StoreSnapshot => publish_result = snap.step()
    end
    None

class \nodoc\ _ReentrantAbortOps is _StoreOps
  let _where: String
  let _return_err: (String | None)
  var _snap: (_StoreSnapshot | None) = None

  new create(at: String, return_err: (String | None) = None) =>
    _where = at
    _return_err = return_err

  fun ref attach(snap: _StoreSnapshot) => _snap = snap

  fun ref after_write(): (String | None) =>
    if _where == "after_write" then
      match _snap
      | let snap: _StoreSnapshot => snap.abort()
      end
      return _return_err
    end
    None

  fun ref after_sync(): (String | None) =>
    if _where == "after_sync" then
      match _snap
      | let snap: _StoreSnapshot => snap.abort()
      end
      return _return_err
    end
    None

  fun ref after_rename(): (String | None) => None

  fun ref after_publish(): (String | None) =>
    if _where == "after_publish" then
      match _snap
      | let snap: _StoreSnapshot => snap.abort()
      end
      return _return_err
    end
    None

class \nodoc\ _UnlinkPendingOps is _StoreOps
  let _pending: files.FilePath

  new create(pending: files.FilePath) => _pending = pending

  fun ref after_write(): (String | None) => None

  fun ref after_sync(): (String | None) =>
    _pending.remove()
    None

  fun ref after_rename(): (String | None) => None
  fun ref after_publish(): (String | None) => None

class \nodoc\ _ScriptedRawWriter is _RawWriter
  let _fd: _OwnedFD
  let _limits: Array[ISize] val
  var calls: USize = 0

  new create(fd: _OwnedFD, limits: Array[ISize] val) =>
    _fd = fd
    _limits = limits

  fun ref apply(ptr: Pointer[U8] tag, count: USize): ISize =>
    let idx = calls
    calls = calls + 1
    let limit = try _limits(idx)? else count.isize() end
    if limit == -2 then return (count + 1).isize() end
    if limit <= 0 then return limit end
    let take = count.min(limit.usize())
    ifdef posix then
      let fd = _fd.fd()
      if fd < 0 then return -1 end
      var n: ISize = -1
      repeat
        n = @write(fd, ptr, take)
      until (n >= 0) or (not _StorageUtil.is_eintr()) end
      n
    else -1
    end
