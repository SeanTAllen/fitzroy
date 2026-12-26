use pt = "pony_test"

class \nodoc\ iso _TestLiveLimits is pt.UnitTest
  fun name(): String => "ledger/live/limits"

  fun apply(h: pt.TestHelper) ? =>
    _exhaustion(h)?
    _destination(h)?
    _size(h)?
    for (n, frame, ordinal) in
      [ as (U64, U64, U64): (0, 2, 1); (2, 2, 1); (1, 0, 1); (1, 2, 2) ]
        .values()
    do
      let f = _LiveCase(_ReceiverFixture.root(h)?)?
      let w = f.start()?
      h.assert_true(w.add(f.k, n, frame, ordinal, []) is _LedgerOrder)
      _retired(h, f, w)?
    end
    let f = _LiveCase(_ReceiverFixture.root(h)?)?
    let w = f.start()?
    w.add(f.k, 1, 2, 1, []) as None
    h.assert_true(w.add(f.k, 1, 2, 1, []) is _LedgerOrder)
    _retired(h, f, w)?
    for pos in [as U64: 0; 1].values() do
      let c = _LiveCase(_ReceiverFixture.root(h)?)?
      let attempt = c.write()?
      let r = c.r
      let short =
        _LedgerReceipt(r.binding, 3, 1, 0, r.previous, pos, 2, r.digest)
      h.assert_true(attempt.prepare(c.k, short) is _LedgerOrder)
      _retired(h, c, attempt)?
    end

  fun _retired(h: pt.TestHelper, f: _LiveCase, w: _WritingLedger) ? =>
    h.assert_true(w.prepare(f.k, f.r) is _LedgerClosed)
    h.assert_eq[USize](1, f.io.closes)
    h.assert_true(f.io.closed and f.io.locked)
    h.assert_false(f.io.tried("attempt-flush"))
    _Resolution.check(h, f.s, 3, 0, None)?

  fun _size(h: pt.TestHelper) ? =>
    let data = _LedgerFixture.bytes(7, 1_048_576)
    let parts: Array[ByteSeq] val =
      recover val
        Array[ByteSeq].init("", 63) .> push(data)
      end
    let s = _History(_ReceiverFixture.root(h)?)?
    let r = _Live.seal(s.binding, 3, None, 1, 1, [data])?
    let k = _Live.request(r)
    let w = _Live.start(_Live.ready(s.dir, 3)?, k, 1_048_604)?
    w.add(k, 1, 1, 1, parts) as None
    _Live.commit(w.prepare(k, r) as _PreparedLedger, r)?.dispose()
    _Live.expect(s, 1, r, [data])
    _Resolution.check(h, s, 3, 1, None)?
    let quota = _LiveCase(_ReceiverFixture.root(h)?)?
    let small = _Live.start(quota.ready, quota.k, 58)?
    small.add(quota.k, 1, 2, 1, []) as None
    h.assert_true(small.add(quota.k, 2, 2, 2, ["abc"]) is _LedgerQuota)
    _retired(h, quota, small)?
    let many = _LiveCase(_ReceiverFixture.root(h)?)?
    let a = _Live.start(many.ready, many.k)?
    let empty: Array[ByteSeq] val = recover Array[ByteSeq].init("", 65) end
    h.assert_true(a.add(many.k, 1, 1, 1, empty) is _MeasureTooManyBuffers)
    _retired(h, many, a)?
    let large = _LiveCase(_ReceiverFixture.root(h)?)?
    let b = _Live.start(large.ready, large.k)?
    let result = b.add(large.k, 1, 1, 1, [data; "x"])
    h.assert_true(result is _MeasureRecordTooLarge)
    _retired(h, large, b)?

  fun _exhaustion(h: pt.TestHelper) ? =>
    let max = U64.max_value()
    let f = _LiveCase(_ReceiverFixture.root(h)?, max - 1)?
    f.prepare()?.dispose()
    let io = _ResolutionProbe(f.d)
    let last = _Live.ready(f.d, max, f.r, io)?
    let b = f.s.binding
    let key = _LedgerRequest(b, max, 2)
    io.reset()
    h.assert_true(last.begin(key, 1) is _LedgerExhausted)
    io.idle(h)
    _Resolution.check(h, f.s, max, 1, None)?
    let d = _ReceiverFixture.root(h)?
    let s = _History(d)?
    let probe = _ResolutionProbe(d)
    let end' = _Live.empty(_Live.ready(d, 3 where io = probe)?, max)?
    probe.reset()
    let k = _LedgerRequest(b, 3, 2)
    h.assert_true(end'.begin(k, 0) is _LedgerExhausted)
    probe.idle(h)
    let r = _Live.seal(b, 3, None, max, max, [])?
    _Live.expect(s, max, r, [])
    _Resolution.check(h, s, 3, 1, None)?
    let z = _LedgerFixture.bytes(0)
    let head = _LedgerReceipt(b, 3, max, max - 1, z, max, 0, z)
    let state = _RestoreLedger(b, 3, head, None) as _LedgerState
    let ops = _ResolutionProbe(d)
    (let dir, _) =
      _LedgerStorage._open(d, false, ops) as (_LedgerDirectory, _ProvisionStage)
    let owner = _ReadyLedger._create(dir, state)
    ops.reset()
    h.assert_true(owner.begin(k, 0) is _LedgerExhausted)
    ops.idle(h)
    _WriterFixture.reopen(d)?

  fun _destination(h: pt.TestHelper) ? =>
    let f = _LiveCase(_ReceiverFixture.root(h)?)?
    let path = _ReceiverFixture.path(f.d, "attempt.3.1")?
    _CoordApp.write_raw(path, "occupied")?
    f.ready.begin(f.k, 59) as String
    h.assert_array_eq[U8]("occupied".array(), _ReadAllBytes(path)?)
    _Live.ready(f.d, 4)?.dispose()
    h.assert_false(path.exists())
    let c = _LiveCase(_ReceiverFixture.root(h)?)?
    _CoordApp.write_raw(c.s.file(3)?, "later")?
    let ready = _Live.empty(c.commit()?, 7)?
    let before = _WriterInventory(c.d)?
    let k = _LedgerRequest(c.s.binding, 3, 3)
    c.io.reset()
    let failure = ready.begin(k, 0) as String
    h.assert_true(failure.contains("destination exists"))
    h.assert_false(c.io.tried("attempt-create"))
    before.check(h)?
    _DriveWriter(h, c.d).reject("unexpected promotion")?
