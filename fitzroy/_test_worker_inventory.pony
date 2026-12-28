use files = "files"
use pt = "pony_test"

class \nodoc\ iso _TestWorkerInventory is pt.UnitTest
  fun name(): String => "ledger/worker/inventory"

  fun apply(h: pt.TestHelper) ? =>
    let root = _ReceiverFixture.root(h)?
    let f = _TestWorkerFixture
    let spec = f.spec()?
    for epoch in [as U64: 0; 9].values() do
      let data = f.bytes(spec, f.id(), epoch)?
      var mask: USize = 0
      while mask < 16 do
        let name': String = epoch.string() + "-" + mask.string()
        let first = _SubDir(h, root, "init-" + name')?
        f.seed(first, data, mask)?
        let trace = _LedgerTrace
        let recoverable = ((mask == 10) or (mask == 11)) and (epoch == 0)
        let gen = _FixedClusterGen(f.other(), recoverable)
        let path = f.file(first)?
        let inode = if recoverable then files.FileInfo(path)?.inode end
        let result = _CommittedStorage.init(first, spec, gen, trace)
        match mask
        | 0 | 1 | 3 | 7 =>
          h.assert_array_eq[U8](f.other(), result as _Bytes)
          h.assert_eq[USize](1, trace.generated)
          f.check(h, first, f.bytes(spec, f.other(), 0)?)?
        else
          if recoverable then
            h.assert_array_eq[U8](f.id(), result as _Bytes)
            h.assert_true(trace.calls.contains("publish"))
            h.assert_true(files.FileInfo(path)?.inode == (inode as U64))
            f.check(h, first, data)?
          else
            result as String
            f.check(h, first, data, mask)?
          end
          h.assert_eq[USize](0, trace.generated)
        end
        let later = _SubDir(h, root, "reserve-" + name')?
        f.seed(later, data, mask)?
        match mask
        | 10 | 14 => f.reserved(h, later, spec, f.id(), epoch + 1)?
        else
          f.reject(_CommittedStorage.reserve(later, spec, f.id()))?
          f.check(h, later, data, mask)?
        end
        mask = mask + 1
      end
    end
    _extra(h, root, spec)?

  fun _extra(h: pt.TestHelper, root: files.FilePath, spec: _CommittedSpec) ? =>
    let f = _TestWorkerFixture
    let data = f.bytes(spec, f.id(), 0)?
    for n in [as USize: 0; 1; 93; 94].values() do
      let temp = _LedgerFixture.bytes(1, n)
      for mask in [as USize: 7; 14].values() do
        let d = _SubDir(h, root, "tmp-" + mask.string() + "-" + n.string())?
        f.seed(d, data, mask, temp)?
        if n > 93 then
          _CommittedStorage.init(d, spec, f.gen()) as String
          f.reject(_CommittedStorage.reserve(d, spec, f.id()))?
          f.check(h, d, data, mask, temp)?
        elseif mask == 7 then
          h.assert_array_eq[U8](
            f.id(), _CommittedStorage.init(d, spec, f.gen()) as _Bytes)
          f.check(h, d, data)?
        else f.reserved(h, d, spec, f.id(), 1)?
        end
      end
    end
    for entry in
      ["output.init"; "output.lock"; "output.epoch"; "output.tmp"].values()
    do
      let d = _SubDir(h, root, entry)?
      let path = f.file(d, entry)?
      let mask: USize =
        match entry
        | "output.lock" => 1
        | "output.epoch" => 3
        else 10
        end
      f.seed(d, data, mask)?
      h.assert_true(path.mkdir())
      _CommittedStorage.init(d, spec, f.gen()) as String
      f.reject(_CommittedStorage.reserve(d, spec, f.id()))?
      h.assert_true(files.FileInfo(path)?.directory)
      h.assert_true(path.remove())
      if (entry == "output.lock") or (entry == "output.init") then
        _CoordApp.write_raw(path, "x")?
        _CommittedStorage.init(d, spec, f.gen()) as String
        f.reject(_CommittedStorage.reserve(d, spec, f.id()))?
        h.assert_array_eq[U8]("x".array(), _ReadAllBytes(path)?)
      end
    end
