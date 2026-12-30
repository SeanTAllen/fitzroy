use crypto = "crypto"
use files = "files"
use pt = "pony_test"

primitive \nodoc\ _SegmentFixture
  fun binding(): _LedgerBinding ? =>
    _LedgerBinding(
      "receiver-1234567".array(),
      "lineage-ABCDEFGH".array(),
      "in\x00",
      "done")?

  fun epoch(): U64 => 0x8000_0000_0000_0001
  fun base(): U64 => 0x1_0000_0002

  fun prior(b: _LedgerBinding): _LedgerReceipt =>
    let sum = _LedgerFixture.bytes(3)
    let prev = _LedgerFixture.bytes(4)
    _LedgerFixture.second(b where previous = prev, pos = base(), digest = sum)

  fun receipt(b: _LedgerBinding): _LedgerReceipt =>
    _LedgerReceipt(
      b,
      epoch(),
      3,
      base(),
      _LedgerFixture.bytes(3),
      base() + 7,
      3,
      bytes().trim(173))

  // These fixtures include independently computed digests.
  fun bytes(): _Bytes =>
    [ 70; 90; 76; 83; 1; 128; 0; 0; 0; 0; 0; 0
      1; 0; 0; 0; 0; 0; 0; 0; 3; 0; 0; 0
      1; 0; 0; 0; 2; 3; 3; 3; 3; 3; 3; 3
      3; 3; 3; 3; 3; 3; 3; 3; 3; 3; 3; 3
      3; 3; 3; 3; 3; 3; 3; 3; 3; 3; 3; 3
      3; 0; 0; 0; 0; 0; 0; 0; 1; 0; 0; 0
      1; 0; 0; 0; 4; 0; 0; 0; 0; 0; 0; 0
      1; 0; 0; 0; 3; 97; 0; 255; 0; 0; 0; 0
      0; 0; 0; 2; 0; 0; 0; 1; 0; 0; 0; 4
      0; 0; 0; 0; 0; 0; 0; 2; 0; 0; 0; 0
      0; 0; 0; 0; 0; 0; 0; 3; 0; 0; 0; 1
      0; 0; 0; 7; 0; 0; 0; 0; 0; 0; 0; 1
      0; 0; 0; 1; 113; 0; 0; 0; 0; 0; 0; 0
      0; 0; 0; 0; 1; 0; 0; 0; 9; 0; 0; 0
      0; 0; 0; 0; 3
      218; 54; 143; 178; 52; 121; 232; 93; 237; 26; 67; 136
      7; 225; 245; 242; 107; 14; 10; 242; 173; 1; 145; 88
      56; 126; 79; 211; 126; 149; 236; 173 ]

  fun filtered(): _Bytes =>
    [ 70; 90; 76; 83; 1; 0; 0; 0; 0; 0; 0; 0
      1; 0; 0; 0; 0; 0; 0; 0; 1; 0; 0; 0
      0; 0; 0; 0; 0; 0; 0; 0; 0; 0; 0; 0
      0; 0; 0; 0; 0; 0; 0; 0; 0; 0; 0; 0
      0; 0; 0; 0; 0; 0; 0; 0; 0; 0; 0; 0
      0; 0; 0; 0; 0; 0; 0; 0; 0; 0; 0; 0
      0; 0; 0; 0; 10; 0; 0; 0; 0; 0; 0; 0
      0
      28; 61; 28; 211; 220; 14; 41; 206; 21; 154; 113; 136
      221; 135; 131; 122; 8; 12; 26; 224; 8; 49; 230; 127
      186; 12; 73; 215; 196; 55; 75; 245 ]

  fun seal(b: _LedgerBinding): _LedgerReceipt ? =>
    let s = _Segment.sealer(b, epoch(), prior(b), 88) as _SegmentSealer
    s.add(1, base() + 2, 1, [[as U8: 97; 0; 255]]) as None
    s.add(2, base() + 2, 2, []) as None
    s.add(3, base() + 5, 1, ["q"]) as None
    s.finish(base() + 7) as _LedgerReceipt

  fun write(out: _CaptureImage, worker: _LedgerReceipt, b: _LedgerBinding)
    : (_LedgerReceipt | _SegmentError)
  =>
    let stream =
      match \exhaustive\ _Segment.writer(out, b, epoch(), prior(b), 88)
      | let w: _SegmentWriter => w
      | let problem: _SegmentError => return problem
      end
    match stream.add(1, base() + 2, 1, ["a"; ""; [as U8: 0; 255]])
    | let err: _SegmentError => return err
    end
    match stream.add(2, base() + 2, 2, [""; ""])
    | let err: _SegmentError => return err
    end
    match stream.add(3, base() + 5, 1, ["q"])
    | let err: _SegmentError => return err
    end
    stream.finish(worker)

  fun record(
    h: (pt.TestHelper | pt.PropertyHelper),
    reader: _SegmentReader,
    seq: U64,
    frame: U64,
    ordinal: U64,
    bytes': _Bytes)
    ?
  =>
    let rec = reader.next() as _ProvisionalRecord
    h.assert_eq[U64](seq, rec.sequence)
    h.assert_eq[U64](frame, rec.frame)
    h.assert_eq[U64](ordinal, rec.ordinal)
    h.assert_array_eq[U8](bytes', rec.payload)

  fun drain(result: (_SegmentReader | _SegmentError))
    : (_LedgerReceipt | _SegmentError)
  =>
    match \exhaustive\ result
    | let err: _SegmentError => err
    | let reader: _SegmentReader =>
      repeat
        match \exhaustive\ reader.next()
        | let _: _ProvisionalRecord => None
        | let done: (_LedgerReceipt | _SegmentError) => return done
        end
      until false end
      _Unreachable()
      _LedgerInvalid
    end

class \nodoc\ iso _TestSegmentBytes is pt.UnitTest
  fun name(): String => "ledger/segment/bytes"

  fun apply(h: pt.TestHelper) ? =>
    let f = _SegmentFixture
    let b = f.binding()?
    let prior = f.prior(b)
    let expected = f.receipt(b)
    let worker = f.seal(b)?
    _LedgerFixture.check(h, expected, worker)
    let out = _CaptureImage
    let saved = f.write(out, worker, b) as _LedgerReceipt
    _LedgerFixture.check(h, expected, saved)
    h.assert_array_eq[U8](f.bytes(), out.data())
    for known in [true; false].values() do
      let input = _ReadImage(f.bytes(), 1)
      let stream =
        if known then _Segment.expected(input, expected)
        else _Segment.after(input, b, prior)
        end
      let reader = stream as _SegmentReader
      h.assert_eq[USize](61, input.reads)
      h.assert_eq[U64](f.epoch(), reader.epoch())
      h.assert_eq[U64](3, reader.cp_id())
      f.record(h, reader, 1, f.base() + 2, 1, [97; 0; 255])?
      h.assert_eq[USize](92, input.reads)
      f.record(h, reader, 2, f.base() + 2, 2, [])?
      h.assert_eq[USize](120, input.reads)
      f.record(h, reader, 3, f.base() + 5, 1, [113])?
      h.assert_eq[USize](149, input.reads)
      _LedgerFixture.check(h, expected, reader.next() as _LedgerReceipt)
      h.assert_eq[USize](206, input.reads)
      h.assert_true(input.requested <= ((3 * 205) + 1))
      h.assert_true(reader.next() is _LedgerClosed)
      h.assert_eq[USize](206, input.reads)
    end
    let failed = _ReadImage(f.bytes(), 1, 92)
    let partial = _Segment.after(failed, b, prior) as _SegmentReader
    f.record(h, partial, 1, f.base() + 2, 1, [97; 0; 255])?
    h.assert_eq[USize](92, failed.reads)
    h.assert_true(partial.next() is _SegmentIOError)
    h.assert_true(partial.next() is _LedgerClosed)
    h.assert_eq[USize](93, failed.reads)

class \nodoc\ iso _TestSegmentChunks is pt.UnitTest
  fun name(): String => "ledger/segment/chunks"

  fun apply(h: pt.TestHelper) ? =>
    let b = _LedgerFixture.owner()?
    let gen =
      recover val
        pt.Generators.zip3[U16, U16, U8](
          pt.Generators.u16(),
          pt.Generators.u16(),
          pt.Generators.u8(1, 80))
      end
    h.for_all[(U16, U16, U8)](gen)(
      {(sample, check)(b) =>
        (let groups, let bits, let width) = sample
        try _CheckSegmentChunks(check, b, groups, bits, width.usize())?
        else check.fail("could not restore split records")
        end
      })?

primitive \nodoc\ _CheckSegmentChunks
  fun apply(
    h: pt.PropertyHelper,
    b: _LedgerBinding,
    groups: U16,
    bits: U16,
    width: USize)
    ?
  =>
    let size = 3 + ((bits.usize() >> 8) % 24)
    let split = 1 + (bits.usize() % (size - 1))
    let left: String val = "s".repeat_str(split)
    let right: _Bytes = _LedgerFixture.bytes(bits.u8(), size - split)
    let payload = _Join([left; right])
    let split_bytes: Array[ByteSeq] val = [""; left; ""; right; ""]
    let out = _CaptureImage
    let worker = _Segment.sealer(b, 1, None, 2_000) as _SegmentSealer
    let writer = _Segment.writer(out, b, 1, None, 2_000) as _SegmentWriter
    let ids = Array[(U64, U64)]
    var i: U16 = 0
    while i < 16 do
      let frame = 1 + (i.u64() / 2)
      let copies = ((groups >> i) and 3).u64().max(if i == 0 then 1 else 0 end)
      var ordinal: U64 = 1
      while ordinal <= copies do
        ids.push((frame, ordinal))
        let seq = ids.size().u64()
        h.assert_true(worker.add(seq, frame, ordinal, [payload]) is None)
        h.assert_true(writer.add(seq, frame, ordinal, split_bytes) is None)
        h.assert_true(out.chunks.contains(left))
        h.assert_true(out.chunks.contains(right))
        ordinal = ordinal + 1
      end
      i = i + 2
    end
    let receipt = worker.finish(10) as _LedgerReceipt
    h.assert_eq[U64](ids.size().u64(), receipt.count)
    _LedgerFixture.check(h, receipt, writer.finish(receipt) as _LedgerReceipt)
    let data = out.data()
    h.assert_eq[USize](117 + ((28 + size) * ids.size()), data.size())
    for known in [true; false].values() do
      let input = _ReadImage(data, width)
      let result =
        if known then _Segment.expected(input, receipt)
        else _Segment.after(input, b, None)
        end
      let reader = result as _SegmentReader
      for (index, (frame, ordinal)) in ids.pairs() do
        let seq = index.u64() + 1
        _SegmentFixture.record(h, reader, seq, frame, ordinal, payload)?
      end
      _LedgerFixture.check(h, receipt, reader.next() as _LedgerReceipt)
      h.assert_true(input.requested <= ((3 * data.size()) + 1))
    end

class \nodoc\ iso _TestSegmentChain is pt.UnitTest
  fun name(): String => "ledger/segment/chain"

  fun apply(h: pt.TestHelper) ? =>
    let b = _SegmentFixture.binding()?
    let out = _CaptureImage
    let first = _filtered(h, out, b, 1, None, 10)?
    h.assert_array_eq[U8](_SegmentFixture.filtered(), out.data())
    h.assert_eq[U64](0, first.count)
    h.assert_eq[U64](1, first.cp_id)
    _no_progress(h, b, first)?
    _retry(h, b, first)?
    let max = U64.max_value()
    let done = _filtered(h, _CaptureImage, b, 2, None, max)?
    let prev = _LedgerFixture.bytes(7)
    let sum = _LedgerFixture.bytes(8)
    let penultimate =
      _LedgerReceipt(b, 2, max - 1, max - 2, prev, max - 1, 0, sum)
    let last = _filtered(h, _CaptureImage, b, max, penultimate, max)?
    h.assert_eq[U64](max, last.cp_id)
    let bad = _LedgerFixture.second(b where pos = 9)
    let other = _LedgerFixture.first(_LedgerFixture.owner()?)
    let unused = _CaptureImage
    let input = _ReadImage([])
    for pair in
      [ as (_LedgerReceipt, _SegmentError):
        (bad, _LedgerInvalid)
        (other, _LedgerMismatch)
        (last, _LedgerExhausted)
        (done, _LedgerExhausted) ].values()
    do
      (let head, let expected) = pair
      h.assert_true(_Segment.sealer(b, max, head, 0) is expected)
      h.assert_true(_Segment.writer(unused, b, max, head, 0) is expected)
      h.assert_true(_Segment.after(input, b, head) is expected)
    end
    h.assert_true(_Segment.expected(input, bad) is _LedgerInvalid)
    h.assert_true(_Segment.sealer(b, 0, None, 0) is _LedgerInvalid)
    h.assert_true(_Segment.writer(unused, b, 0, None, 0) is _LedgerInvalid)
    h.assert_true(_Segment.sealer(b, 1, penultimate, 0) is _LedgerStale)
    h.assert_true(_Segment.writer(unused, b, 1, penultimate, 0) is _LedgerStale)
    h.assert_eq[USize](0, unused.writes)
    h.assert_eq[USize](0, input.reads)
    _links(h, b)

  fun _links(h: pt.TestHelper, b: _LedgerBinding) =>
    let f = _SegmentFixture
    let prior = f.prior(b)
    for offset in [as USize: 20; 28; 29].values() do
      let data = f.bytes().clone()
      try data(offset)? = 9 else h.fail("bad fixture offset") end
      let input = _ReadImage(consume data, 1)
      h.assert_true(_Segment.after(input, b, prior) is _LedgerMismatch)
      h.assert_eq[USize](61, input.reads)
    end
    for offset in [as USize: 28; 29].values() do
      let data = f.filtered().clone()
      try data(offset)? = 1 else h.fail("bad genesis offset") end
      let input = _ReadImage(consume data, 1)
      h.assert_true(_Segment.after(input, b, None) is _LedgerMismatch)
      h.assert_eq[USize](61, input.reads)
    end
    let later = f.epoch() + 1
    let sum = prior.digest
    let newer =
      _LedgerFixture.second(b, later where pos = f.base(), digest = sum)
    let old = _ReadImage(f.bytes(), 1)
    h.assert_true(_Segment.after(old, b, newer) is _LedgerStale)
    h.assert_eq[USize](61, old.reads)
    let gap = _ReadImage(f.bytes(), 1)
    h.assert_true(_Segment.after(gap, b, None) is _LedgerMismatch)
    h.assert_eq[USize](61, gap.reads)

  fun _filtered(
    h: pt.TestHelper,
    out: _CaptureImage,
    b: _LedgerBinding,
    epoch: U64,
    head: (_LedgerReceipt | None),
    position: U64)
    : _LedgerReceipt ?
  =>
    let worker = _Segment.sealer(b, epoch, head, 0) as _SegmentSealer
    let writer = _Segment.writer(out, b, epoch, head, 0) as _SegmentWriter
    let receipt = worker.finish(position) as _LedgerReceipt
    let saved = writer.finish(_LedgerFixture.copy(receipt)?) as _LedgerReceipt
    _LedgerFixture.check(h, receipt, saved)
    let input = _ReadImage(out.data())
    let reader = _Segment.after(input, b, head) as _SegmentReader
    _LedgerFixture.check(h, receipt, reader.next() as _LedgerReceipt)
    h.assert_true(worker.finish(position) is _LedgerClosed)
    h.assert_true(writer.finish(receipt) is _LedgerClosed)
    h.assert_true(worker.add(1, position, 1, []) is _LedgerClosed)
    h.assert_true(writer.add(1, position, 1, []) is _LedgerClosed)
    h.assert_eq[USize](2, out.writes)
    receipt

  fun _no_progress(h: pt.TestHelper, b: _LedgerBinding, first: _LedgerReceipt)
    ?
  =>
    for filtered in [false; true].values() do
      let out = _CaptureImage
      let s = _Segment.sealer(b, 1, first, 28) as _SegmentSealer
      let w = _Segment.writer(out, b, 1, first, 28) as _SegmentWriter
      if filtered then
        let terminal = s.finish(first.position) as _LedgerReceipt
        h.assert_true(terminal.terminal())
        h.assert_eq[U64](2, terminal.cp_id)
        h.assert_true(w.finish(first) is _LedgerMismatch)
      else
        h.assert_true(s.add(1, first.position, 1, []) is _LedgerOrder)
        h.assert_true(w.add(1, first.position, 1, []) is _LedgerOrder)
      end
      h.assert_true(s.finish(first.position + 1) is _LedgerClosed)
      h.assert_true(w.finish(first) is _LedgerClosed)
      h.assert_eq[USize](1, out.writes)
    end

  fun _retry(h: pt.TestHelper, b: _LedgerBinding, first: _LedgerReceipt) ? =>
    let f = _SegmentFixture
    let old = _CaptureImage
    let worker = _Segment.sealer(b, 1, first, 28) as _SegmentSealer
    let writer = _Segment.writer(old, b, 1, first, 28) as _SegmentWriter
    worker.add(1, 20, 1, []) as None
    writer.add(1, 20, 1, []) as None
    let original = worker.finish(20) as _LedgerReceipt
    writer.finish(original) as _LedgerReceipt
    let replacement = _CaptureImage
    let retry = _filtered(h, replacement, b, 3, first, 12)?
    h.assert_array_eq[U8](first.digest, retry.previous)
    // Both segments follow the same head. Only the replacement matches
    // the new head in the manifest.
    let link = _Segment.after(_ReadImage(old.data()), b, first)
    _LedgerFixture.check(h, original, f.drain(link) as _LedgerReceipt)
    let stale = _Segment.expected(_ReadImage(old.data()), retry)
    h.assert_true(stale is _LedgerMismatch)
    let wrong = _Segment.expected(_ReadImage(replacement.data()), original)
    h.assert_true(wrong is _LedgerMismatch)
    let state = _RestoreLedger(b, 4, retry, None) as _LedgerState
    let bytes = _LedgerManifestFile.encode(state) as _Bytes
    let manifest = _LedgerManifestFile.decode(bytes) as _LedgerState
    let head = manifest.head as _LedgerReceipt
    h.assert_eq[U64](3, head.epoch)
    let read = _Segment.expected(_ReadImage(replacement.data()), head)
    _LedgerFixture.check(h, retry, f.drain(read) as _LedgerReceipt)

class \nodoc\ iso _TestSegmentAgreement is pt.UnitTest
  fun name(): String => "ledger/segment/agreement"

  fun apply(h: pt.TestHelper) ? =>
    let f = _SegmentFixture
    let b = f.binding()?
    let r = f.receipt(b)
    let e = r.epoch
    let p = r.base
    let prev = r.previous
    let pos = r.position
    let sum = r.digest
    let other = _LedgerFixture.owner()?
    for changed in
      [ _LedgerReceipt(b, e + 1, 3, p, prev, pos, 3, sum)
        _LedgerReceipt(b, e, 4, p, prev, pos, 3, sum)
        _LedgerReceipt(b, e, 3, p - 1, prev, pos, 3, sum)
        _LedgerReceipt(b, e, 3, p, sum, pos, 3, sum)
        _LedgerReceipt(b, e, 3, p, prev, pos + 1, 3, sum)
        _LedgerReceipt(b, e, 3, p, prev, pos, 4, sum)
        _LedgerReceipt(b, e, 3, p, prev, pos, 3, prev)
        _LedgerReceipt(other, e, 3, p, prev, pos, 3, sum) ].values()
    do
      h.assert_true(changed.valid())
      let expected = _Segment.expected(_ReadImage(f.bytes()), changed)
      h.assert_true(f.drain(expected) is _LedgerMismatch)
      h.assert_true(f.write(_CaptureImage, changed, b) is _LedgerMismatch)
    end
    let worker = _Segment.sealer(b, 1, None, 57) as _SegmentSealer
    worker.add(1, 1, 1, ["x"]) as None
    worker.add(2, 1, 2, []) as None
    let receipt = worker.finish(1) as _LedgerReceipt
    for omit in [true; false].values() do
      let out = _CaptureImage
      let writer = _Segment.writer(out, b, 1, None, 57) as _SegmentWriter
      writer.add(1, 1, 1, [if omit then "x" else "y" end]) as None
      if not omit then writer.add(2, 1, 2, []) as None end
      let before = out.writes
      h.assert_true(writer.finish(receipt) is _LedgerMismatch)
      h.assert_true(writer.finish(receipt) is _LedgerClosed)
      h.assert_true(writer.add(2, 1, 2, []) is _LedgerClosed)
      h.assert_eq[USize](before, out.writes)
    end
    _owners(h, b)?

  fun _owners(h: pt.TestHelper, b: _LedgerBinding) ? =>
    let f = _SegmentFixture
    let id = b.receiver
    let job = b.lineage
    let stream = b.stream
    let schema = b.schema
    let baseline = _Segment.sealer(b, 1, None, 0) as _SegmentSealer
    let genesis = baseline.finish(10) as _LedgerReceipt
    for owner in
      [ _LedgerBinding(job, job, stream, schema)?
        _LedgerBinding(id, id, stream, schema)?
        _LedgerBinding(id, job, "i", schema)?
        _LedgerBinding(id, job, stream, "done2")?
        _LedgerBinding(id, job, "in", "\x00done")? ].values()
    do
      let s = _Segment.sealer(owner, 1, None, 0) as _SegmentSealer
      let different = s.finish(10) as _LedgerReceipt
      h.assert_false(_DigestBytes.equal(genesis.digest, different.digest))
      let link = _Segment.after(_ReadImage(f.filtered()), owner, None)
      h.assert_true(f.drain(link) is _LedgerMismatch)
    end

class \nodoc\ iso _TestSegmentLimits is pt.UnitTest
  fun name(): String => "ledger/segment/limits"

  fun apply(h: pt.TestHelper) ? =>
    let f = _SegmentFixture
    let b = f.binding()?
    let data = _LedgerFixture.bytes(255, 1_048_575)
    let full: Array[ByteSeq] val = [data; "a"]
    let blank: Array[ByteSeq] val = recover val Array[ByteSeq].init("", 64) end
    let out = _CaptureImage
    let worker = _Segment.sealer(b, 1, None, 1_048_632) as _SegmentSealer
    let writer = _Segment.writer(out, b, 1, None, 1_048_632) as _SegmentWriter
    worker.add(1, 1, 1, full) as None
    writer.add(1, 1, 1, full) as None
    worker.add(2, 1, 2, blank) as None
    writer.add(2, 1, 2, blank) as None
    let receipt = worker.finish(1) as _LedgerReceipt
    _LedgerFixture.check(h, receipt, writer.finish(receipt) as _LedgerReceipt)
    let bytes = out.data()
    for known in [true; false].values() do
      let input = _ReadImage(bytes, 512)
      let stream =
        if known then _Segment.expected(input, receipt)
        else _Segment.after(input, b, None)
        end
      let reader = stream as _SegmentReader
      f.record(h, reader, 1, 1, 1, _Join(full))?
      f.record(h, reader, 2, 1, 2, [])?
      _LedgerFixture.check(h, receipt, reader.next() as _LedgerReceipt)
      h.assert_true(input.requested <= ((3 * bytes.size()) + 1))
    end
    let over: Array[ByteSeq] val = [data; "aa"]
    let extra: Array[ByteSeq] val = recover val Array[ByteSeq].init("", 65) end
    for pair in
      [ as (Array[ByteSeq] val, _LedgerIntervalError):
        (over, _MeasureRecordTooLarge)
        (extra, _MeasureTooManyBuffers)
        (blank, _LedgerQuota) ].values()
    do
      (let chunks, let issue) = pair
      let target = _CaptureImage
      let s = _Segment.sealer(b, 1, None, 1_048_631) as _SegmentSealer
      let w = _Segment.writer(target, b, 1, None, 1_048_631) as _SegmentWriter
      w.add(1, 1, 1, full) as None
      s.add(1, 1, 1, full) as None
      h.assert_true(w.add(2, 1, 2, chunks) is issue)
      h.assert_true(s.add(2, 1, 2, chunks) is issue)
      h.assert_true(w.finish(receipt) is _LedgerClosed)
      h.assert_true(s.finish(1) is _LedgerClosed)
      h.assert_eq[USize](2, target.writes)
    end
    for bad_end in [true; false].values() do
      let target = _CaptureImage
      let s = _Segment.sealer(b, 1, None, 56) as _SegmentSealer
      let w = _Segment.writer(target, b, 1, None, 56) as _SegmentWriter
      w.add(1, 2, 1, []) as None
      s.add(1, 2, 1, []) as None
      if bad_end then
        h.assert_true(w.finish(receipt) is _LedgerOrder)
        h.assert_true(s.finish(1) is _LedgerOrder)
      else
        h.assert_true(w.add(2, 2, 1, []) is _LedgerOrder)
        h.assert_true(s.add(2, 2, 1, []) is _LedgerOrder)
      end
      h.assert_true(w.finish(receipt) is _LedgerClosed)
      h.assert_true(s.finish(2) is _LedgerClosed)
      h.assert_eq[USize](2, target.writes)
    end
    for size in [as _Bytes: [0; 16; 0; 1]; [255; 255; 255; 255]].values() do
      let large = _Join([f.bytes().trim(0, 85); size])
      for known in [true; false].values() do
        let input = _ReadImage(large, 1)
        let stream =
          if known then _Segment.expected(input, f.receipt(b))
          else _Segment.after(input, b, f.prior(b))
          end
        let reader = stream as _SegmentReader
        h.assert_true(reader.next() is _MeasureRecordTooLarge)
        h.assert_true(reader.next() is _LedgerClosed)
        h.assert_eq[USize](89, input.reads)
        h.assert_eq[USize](61, input.largest)
      end
    end

class \nodoc\ iso _TestSegmentFailures is pt.UnitTest
  fun name(): String => "ledger/segment/failures"

  fun apply(h: pt.TestHelper) ? =>
    let f = _SegmentFixture
    let bytes = f.bytes()
    for known in [true; false].values() do
      for i in bytes.keys() do
        _fails(h, known, _ReadImage(bytes.trim(0, i)), _LedgerInvalid)?
        _fails(h, known, _ReadImage(bytes, 1, i), _SegmentIOError)?
      end
      _fails(h, known, _ReadImage(bytes, 1, bytes.size()), _SegmentIOError)?
      _fails(h, known, _ReadImage(bytes, 0), _SegmentIOError)?
      let excessive = _ReadImage(bytes)
      excessive.extra = true
      excessive.eof = files.FileOK
      _fails(h, known, excessive, _SegmentIOError)?
      let false_eof = _ReadImage(bytes)
      false_eof.extra = true
      _fails(h, known, false_eof, _SegmentIOError)?
      let empty = _ReadImage(bytes)
      empty.eof = files.FileOK
      _fails(h, known, empty, _SegmentIOError)?
      let trailing = _ReadImage(_Join([bytes; "!"]))
      _fails(h, known, trailing, _LedgerInvalid)?
      for edit in
        [ as (USize, U8, _SegmentError):
          (0, 0, _LedgerInvalid)
          (4, 2, _SegmentVersion)
          (89, 0, _LedgerMismatch)
          (204, 0, _LedgerMismatch) ].values()
      do
        (let offset, let value, let issue) = edit
        let changed = bytes.clone()
        changed(offset)? = value
        _fails(h, known, _ReadImage(consume changed), issue)?
      end
    end
    for edit in
      [ as (USize, U8, _SegmentError):
        (68, 2, _LedgerOrder)
        (76, 2, _LedgerOrder)
        (84, 0, _LedgerOrder)
        (164, 6, _LedgerOrder)
        (172, 4, _LedgerInvalid) ].values()
    do
      (let offset, let value, let issue) = edit
      let changed = _reseal(bytes, offset, value)?
      _fails(h, false, _ReadImage(changed), issue)?
      if offset < 92 then
        // The second ordinal can also fail after a bad first frame.
        // Require rejection before the reader asks for the second record.
        for known in [true; false].values() do
          _fails(h, known, _ReadImage(changed, 1, 92), issue)?
        end
      end
    end
    _writes(h)?
    _digest_errors(h)?

  fun _digest_errors(h: pt.TestHelper) ? =>
    let b = _SegmentFixture.binding()?
    let header = _SegmentHeader(b, 1, 1, 0, _DigestBytes.zero())
    let sum = crypto.Digest.sha256()?
    sum.final()?
    let out = _CaptureImage
    let record = _SegmentSealer._create(header, 28, sum, out)
    h.assert_true(record.add(1, 1, 1, []) is _SegmentDigestError)
    h.assert_true(record.finish(1) is _LedgerClosed)
    let trailer = _SegmentSealer._create(header, 0, sum, out)
    h.assert_true(trailer.finish(1) is _SegmentDigestError)
    h.assert_true(trailer.add(1, 1, 1, []) is _LedgerClosed)
    h.assert_eq[USize](0, out.writes)
    let input = _ReadImage(_SegmentFixture.filtered().trim(61))
    let reader = _SegmentReader._create(input, header, None, sum)
    h.assert_true(reader.next() is _SegmentDigestError)
    h.assert_true(reader.next() is _LedgerClosed)
    h.assert_eq[USize](1, input.reads)

  fun _fails(
    h: pt.TestHelper,
    known: Bool,
    input: _ReadImage,
    issue: _SegmentError)
    ?
  =>
    let f = _SegmentFixture
    let b = f.binding()?
    let result =
      if known then _Segment.expected(input, f.receipt(b))
      else _Segment.after(input, b, f.prior(b))
      end
    h.assert_true(f.drain(result) is issue, "read " + input.reads.string())
    match result
    | let reader: _SegmentReader =>
      let reads = input.reads
      h.assert_true(reader.next() is _LedgerClosed)
      h.assert_eq[USize](reads, input.reads)
    end

  fun _reseal(bytes: _Bytes, offset: USize, value: U8): _Bytes ? =>
    let prefix =
      "receiver-1234567lineage-ABCDEFGH" +
      "\x00\x00\x00\x03in\x00\x00\x00\x00\x04done"
    let changed = bytes.trim(0, 173).clone()
    changed(offset)? = value
    let body: _Bytes = consume changed
    let sum = _DigestBytes.sha256(String.from_array(_Join([prefix; body])))?
    _Join([body; sum])

  fun _writes(h: pt.TestHelper) ? =>
    let f = _SegmentFixture
    let b = f.binding()?
    let worker = f.receipt(b)
    let complete = _CaptureImage
    f.write(complete, worker, b) as _LedgerReceipt
    var i: USize = 1
    while i <= complete.writes do
      let out = _CaptureImage(i)
      h.assert_true(f.write(out, worker, b) is _SegmentIOError)
      h.assert_eq[USize](i, out.writes)
      i = i + 1
    end
    for fail in [as USize: 2; 3].values() do
      let out = _CaptureImage(fail)
      let w = _Segment.writer(out, b, 1, None, 28) as _SegmentWriter
      let s = _Segment.sealer(b, 1, None, 28) as _SegmentSealer
      s.add(1, 1, 1, []) as None
      let receipt = s.finish(1) as _LedgerReceipt
      if fail == 2 then
        h.assert_true(w.add(1, 1, 1, []) is _SegmentIOError)
      else
        w.add(1, 1, 1, []) as None
        h.assert_true(w.finish(receipt) is _SegmentIOError)
      end
      h.assert_true(w.add(2, 1, 2, []) is _LedgerClosed)
      h.assert_true(w.finish(receipt) is _LedgerClosed)
      h.assert_eq[USize](fail, out.writes)
    end
