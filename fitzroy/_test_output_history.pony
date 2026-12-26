use pt = "pony_test"

class \nodoc\ iso _TestOutputHistory is pt.UnitTest
  fun name(): String => "ledger/output/history"

  fun apply(h: pt.TestHelper) ? =>
    _golden(h)?
    for order in [as U64: 0; U64.max_value(); 0x5555; 0xaaaa].values() do
      _OutputTrace(h, order, 9, "a\x00b", 1, 2, 2, 3)?
      _OutputTrace(h, order, 9, "", 0, 3, 4, 1)?
    end
    let gen =
      recover val
        pt.Generators.zip4[U64, U64, String, USize](
          pt.Generators.u64(),
          pt.Generators.u64(1, 40),
          pt.Generators.byte_string(pt.Generators.u8(), 0, 512),
          pt.Generators.usize(0, 512))
      end
    h.for_all[(U64, U64, String, USize)](gen)(
      {(sample, check) ? =>
        (let order, let frame, let text, let cut) = sample
        let left = (order >> 32) % 5
        let right = (order >> 40) % 5
        let gap = (order >> 48) % 40
        _OutputTrace(
          check,
          order,
          frame,
          text,
          cut % (text.size() + 1),
          left + 1,
          right + 1,
          gap + 1)?
      })?

  fun _golden(h: pt.TestHelper) ? =>
    let f = _SegmentFixture
    let c = _TestOutputFixture(h, f.epoch(), 0x55)?
    c.start(f.prior(c.b) where quota = 88)?
    let base = f.base()
    let parts: Array[ByteSeq] val = ["a"; ""; [as U8: 0; 255]]
    c.data(3, 1, base + 2, 1, parts)?
    c.data(3, 2, base + 2, 2, [])?
    c.data(3, 3, base + 5, 1, ["q"])?
    let proof = f.receipt(c.b)
    c.prepare(proof)?
    c.commit(proof)?
    c.drain(proof)?

    for infer in [true; false].values() do
      let s =
        _Segment.sealer(c.b, f.epoch(), f.prior(c.b), 88) as _SegmentSealer
      if infer then
        (let seq, let ord, let err) = s.record(base + 2, parts)
        h.assert_true(err is None)
        h.assert_eq[U64](1, seq)
        h.assert_eq[U64](1, ord)
        s.add(2, base + 2, 2, []) as None
        (let seq', let ord', let err') = s.record(base + 5, ["q"])
        h.assert_true(err' is None)
        h.assert_eq[U64](3, seq')
        h.assert_eq[U64](1, ord')
      else
        s.add(1, base + 2, 1, parts) as None
        (let seq, let ord, let err) = s.record(base + 2, [])
        h.assert_true(err is None)
        h.assert_eq[U64](2, seq)
        h.assert_eq[U64](2, ord)
        s.add(3, base + 5, 1, ["q"]) as None
      end
      let r = s.finish(proof.position) as _LedgerReceipt
      _LedgerFixture.check(h, proof, r)
      _closed(h, s)
    end

  fun _closed(h: pt.TestHelper, s: _SegmentSealer) =>
    h.assert_true(s.record(1, [])._3 is _LedgerClosed)
    h.assert_true(s.add(1, 1, 1, []) is _LedgerClosed)
    h.assert_true(s.finish(1) is _LedgerClosed)

primitive \nodoc\ _OutputTrace
  fun apply(
    h: _SnapCheck,
    order: U64,
    frame: U64,
    text: String,
    cut: USize,
    left: U64,
    right: U64,
    gap: U64)
    ?
  =>
    let c = _TestOutputFixture(h, 5, order)?
    let raw: Array[ByteSeq] val = [text]
    let parts: Array[ByteSeq] val = [text.trim(0, cut); ""; text.trim(cut)]
    let quota = (left + right) * (28 + text.size().u64())
    h.assert_true(c.start(None, quota)?.can_advance())
    var head: (_LedgerReceipt | None) = None
    for id in [as U64: 1; 2].values() do
      let a = (id - 1) * 100
      let pos = a + frame
      let s = _Segment.sealer(c.b, 5, head, quota) as _SegmentSealer
      var seq: U64 = 0
      for (at, count) in [(pos, left); (pos + gap, right)].values() do
        var ordinal: U64 = 0
        while ordinal < count do
          seq = seq + 1
          ordinal = ordinal + 1
          c.data(id, seq, at, ordinal, parts)?
          s.add(seq, at, ordinal, raw) as None
        end
      end
      let r = s.finish(a + 100) as _LedgerReceipt
      c.prepare(r)?
      let ok = c.commit(r)?
      h.assert_eq[U64](a + 100, ok.position())
      h.assert_eq[U64](quota, ok.quota)
      h.assert_true(ok.can_advance())
      head = r
    end
    c.drain(head)?
