use files = "files"
use pt = "pony_test"

class \nodoc\ iso _TestPairInventory is pt.UnitTest
  fun name(): String => "committed/coord/store/inventory"

  fun apply(h: pt.TestHelper) ? =>
    let f = _TestWorkerFixture
    for role in [_CoordConnectorRole; _CoordListenerRole].values() do
      let p = _TestPairFiles(role)?
      let data = p.bytes(f.id())?
      let root = _ReceiverFixture.root(h)?
      var mask: USize = 0
      while mask < 16 do
        let d = _SubDir(h, root, mask.string())?
        p.seed(d, data, mask)?
        let trace = _LedgerTrace
        let published = (mask == 10) or (mask == 11)
        let path = f.file(d, "pair.epoch")?
        let inode = if published then files.FileInfo(path)?.inode end
        let result = p.init(d, f.id(), trace)
        match mask
        | 0 | 1 | 3 | 7 =>
          h.assert_array_eq[U8](f.id(), result as _Bytes)
          p.verify(d, data)?
        | 10 | 11 =>
          h.assert_array_eq[U8](f.id(), result as _Bytes)
          h.assert_eq[USize](0, trace.generated)
          h.assert_true(trace.calls.contains("publish"))
          h.assert_eq[U64](inode as U64, files.FileInfo(path)?.inode)
          p.verify(d, data)?
        else
          result as String
          h.assert_eq[USize](0, trace.generated)
          p.verify(d, data, mask)?
        end
        mask = mask + 1
      end
      _extra(h, p, root, data)?
    end

  fun _extra(
    h: pt.TestHelper,
    p: _TestPairFiles,
    root: files.FilePath,
    data: _Bytes)
    ?
  =>
    let f = _TestWorkerFixture
    for n in [as USize: 0; 102; 103].values() do
      let d = _SubDir(h, root, "temp-" + n.string())?
      let temp = _LedgerFixture.bytes(1, n)
      p.seed(d, data, 7, temp)?
      if n > 102 then
        p.init(d, f.id()) as String
        p.verify(d, data, 7, temp)?
      else
        h.assert_array_eq[U8](f.id(), p.init(d, f.id()) as _Bytes)
        p.verify(d, data)?
      end
    end
    for (i, entry) in p.names.pairs() do
      let d = _SubDir(h, root, entry)?
      let path = f.file(d, entry)?
      let mask: USize = if i == 0 then 10 elseif i == 1 then 1 else 3 end
      p.seed(d, data, mask)?
      h.assert_true(path.mkdir())
      p.init(d, f.id()) as String
      h.assert_true(files.FileInfo(path)?.directory)
      h.assert_true(path.remove())
      if i < 2 then
        _CoordApp.write_raw(path, "keep")?
        p.init(d, f.id()) as String
        h.assert_array_eq[U8]("keep".array(), _ReadAllBytes(path)?)
        h.assert_true(path.remove())
      end
      p.verify(d, data, mask)?
    end
    let wrong = _TestPairFiles(p.other)?
    for mask in [as USize: 1; 3; 7; 11].values() do
      let d = _SubDir(h, root, "wrong-" + mask.string())?
      p.seed(d, data, mask)?
      wrong.init(d, f.id()) as String
      p.verify(d, data, mask)?
    end
    let store = _SubDir(h, root, "existing")?
    p.seed(store, data, 10)?
    let opening = _PairStorage.open(store, p.spec, f.id()) as _OpeningPair
    (opening.step() as _VerifiedPairStore).dispose()
    p.verify(store, data)?
