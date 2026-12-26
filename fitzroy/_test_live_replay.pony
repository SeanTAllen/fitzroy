use files = "files"
use pt = "pony_test"

class \nodoc\ iso _TestLiveReplay is pt.UnitTest
  fun name(): String => "ledger/live/replay"

  fun apply(h: pt.TestHelper) ? =>
    _two_frames(h)?
    let root = _ReceiverFixture.root(h)?
    let gen = recover pt.Generators.u16() end
    h.for_all[U16](gen)(
      {(sample, check)(root) =>
        try _LiveHistory(check, root, sample)?
        else check.fail("live replay failed for " + sample.string())
        end
      })?

  fun _two_frames(h: pt.TestHelper) ? =>
    let d = _ReceiverFixture.root(h)?
    let s = _History(d)?
    let b = s.binding
    let k = _LedgerRequest(b, 3, 1)
    let w = _Live.start(_Live.ready(d, 3)?, k, 59)?
    let worker = _Segment.sealer(b, 3, None, 59) as _SegmentSealer
    worker.add(1, 2, 1, [""]) as None
    worker.add(2, 4, 1, ["abc"]) as None
    let receipt = worker.finish(5) as _LedgerReceipt
    let copy = _Live.request(_LedgerFixture.copy(receipt)?)
    h.assert_true(copy.binding isnt k.binding)
    w.add(copy, 1, 2, 1, []) as None
    w.add(_LedgerRequest(b, 3, 1), 2, 4, 1, ["ab"; "c"]) as None
    let prepared = w.prepare(k, receipt) as _PreparedLedger
    _Live.commit(prepared, receipt)?.dispose()
    let probe = _SnapshotProbe
    let input = _PullSnapshot(h, _LedgerSnapshot(d, probe), probe)
    let hdr = input() as _SnapshotHeader
    h.assert_true(b.matches(hdr.binding as _LedgerBinding))
    h.assert_eq[U64](5, hdr.position)
    let first = input() as _SnapshotInterval
    h.assert_eq[U64](3, first.epoch)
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

primitive \nodoc\ _LiveHistory
  fun apply(h: _SnapCheck, root: files.FilePath, sample: U16) ? =>
    let d = files.FilePath.mkdtemp(root, "live")?
    let s = _History(d)?
    var owner = _Live.ready(d, 3)?
    let bound = (sample.usize() % 3) + 1
    var i: USize = 0
    while i < bound do
      let frame = (i.u64() * 3) + 2
      let position = frame + 1
      let bytes: _Bytes = [sample.u8(); 0; i.u8(); (sample >> 8).u8()]
      let split = (sample.usize() + i) % 5
      let records: Array[_Bytes] val =
        match (sample >> (i * 2).u16()) and 3
        | 0 => []
        | 1 => ["".array()]
        | 2 => [bytes]
        else ["".array(); bytes]
        end
      let prior = s.head(i)?
      let r = _Live.seal(s.binding, 3, prior, frame, position, records)?
      _Live.expect(s, frame, r, records)
      let k = _Live.request(r)
      let writer = _Live.start(owner, k)?
      for (j, data) in records.pairs() do
        let n = j.u64() + 1
        let parts: Array[ByteSeq] val = [data.trim(0, split); data.trim(split)]
        writer.add(k, n, frame, n, parts) as None
      end
      let p = writer.prepare(k, r) as _PreparedLedger
      _LedgerFixture.check(h, r, p.receipt)
      owner = _Live.commit(p, r)?
      _LedgerFixture.check(h, r, owner.state.head as _LedgerReceipt)
      i = i + 1
    end
    owner.dispose()
    _Resolution.check(h, s, 3, bound, None)?
