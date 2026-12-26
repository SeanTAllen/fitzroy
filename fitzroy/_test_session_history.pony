use files = "files"
use pt = "pony_test"

class \nodoc\ iso _TestSessionHistory is pt.UnitTest
  fun name(): String => "ledger/session/history"

  fun apply(h: pt.TestHelper) ? =>
    _two_frames(h)?
    let root = _ReceiverFixture.root(h)?
    _SessionHistory(h, root, 7)?
    let gen = recover pt.Generators.u16() end
    h.for_all[U16](gen)(
      {(sample, check)(root) =>
        try _SessionHistory(check, root, sample)?
        else check.fail("session failed for " + sample.string())
        end
      })?

  fun _two_frames(h: pt.TestHelper) ? =>
    let s = _History(_ReceiverFixture.root(h)?)?
    let c = _TestSessionFixture(h, s, 1)?
    c.start()?
    let k = _LedgerRequest(s.binding, 1, 1)
    let worker = _Segment.sealer(s.binding, 1, None, 59) as _SegmentSealer
    worker.add(1, 2, 1, []) as None
    worker.add(2, 4, 1, ["abc"]) as None
    let r = worker.finish(5) as _LedgerReceipt
    c.data(k, 1, 2, 1, [""])?
    c.data(k, 2, 4, 1, ["ab"; "c"])?
    c.prepare(r)?
    _Snapshots.read(h, s, 0, s.dir)?
    c.commit(r)?
    c.drain(r)?
    let probe = _SnapshotProbe
    let input = _PullSnapshot(h, _LedgerSnapshot(s.dir, probe), probe)
    let hdr = input() as _SnapshotHeader
    h.assert_true(s.binding.matches(hdr.binding as _LedgerBinding))
    h.assert_eq[U64](5, hdr.position)
    let first = input() as _SnapshotInterval
    h.assert_eq[U64](1, first.epoch)
    h.assert_eq[U64](1, first.cp_id)
    h.assert_eq[U64](5, first.position)
    h.assert_eq[U64](2, first.count)
    for i in [as U64: 1; 2].values() do
      let record = input() as _ProvisionalRecord
      h.assert_eq[U64](i, record.sequence)
      h.assert_eq[U64](2 * i, record.frame)
      h.assert_eq[U64](1, record.ordinal)
      let text = if i == 1 then "" else "abc" end
      h.assert_array_eq[U8](text.array(), record.payload)
    end
    h.assert_true(input() is _SnapshotEnd)
    input.retired()

primitive \nodoc\ _SessionHistory
  fun apply(h: _SnapCheck, root: files.FilePath, sample: U16) ? =>
    let s = _History(files.FilePath.mkdtemp(root, "session")?)?
    let c = _TestSessionFixture(h, s where quota' = 64)?
    c.start()?
    let count = (sample.usize() % 3) + 1
    var i: USize = 0
    while i < count do
      let frame = (3 * i.u64()) + 1
      let bytes: _Bytes = [sample.u8(); 0; (sample >> 8).u8(); i.u8()]
      let records: Array[_Bytes] val =
        match (sample >> (i * 2).u16()) and 3
        | 0 => []
        | 1 => ["".array()]
        | 2 => [bytes]
        else [bytes; "".array()]
        end
      let r = _Live.seal(s.binding, 3, s.head(i)?, frame, frame + 1, records)?
      _Live.expect(s, frame, r, records)
      let k = _Live.request(r)
      let split = (sample.usize() + i) % 5
      for (j, payload) in records.pairs() do
        let n = j.u64() + 1
        c.data(k, n, frame, n, [payload.trim(0, split); payload.trim(split)])?
      end
      c.prepare(r)?
      _Snapshots.read(h, s, i, s.dir)?
      c.commit(r)?
      i = i + 1
      _Snapshots.read(h, s, i, s.dir)?
    end
    c.drain(s.head(count)?)?
    _Resolution.check(h, s, 3, count, None)?
