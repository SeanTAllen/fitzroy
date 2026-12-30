use crypto = "crypto"
use pt = "pony_test"

class \nodoc\ iso _TestLedgerTerminal is pt.UnitTest
  fun name(): String => "ledger/terminal/order"

  fun apply(h: pt.TestHelper) ? =>
    let f = _LedgerFixture
    let b = f.owner()?
    let max = U64.max_value()
    h.assert_false(f.second(b where base = max, pos = max).valid())
    h.assert_false(f.second(b where base = 1, pos = 1, cp = 3).valid())
    h.assert_true(f.second(b where base = 1, pos = 1).valid())
    h.assert_true(_LedgerInterval(0, 0).finish(0) is _LedgerOrder)
    h.assert_true(_LedgerInterval(max, 0).finish(max) is _LedgerOrder)
    h.assert_true(_LedgerInterval(0, 28).add(1, 0, 1, [])._2 is _LedgerOrder)
    h.assert_true(_LedgerInterval(7, 27).add(1, 0, 1, [])._2 is _LedgerQuota)
    for frame in [as U64: 0; 8].values() do
      let mixed = _LedgerInterval(7, 56)
      _CheckInterval.added(h, mixed.add(1, frame, 1, []), 0)
      h.assert_true(mixed.add(2, 8 - frame, 1, [])._2 is _LedgerOrder)
      let wrong = _LedgerInterval(7, 28)
      _CheckInterval.added(h, wrong.add(1, frame, 1, []), 0)
      let pos: U64 = if frame == 0 then 8 else 7 end
      h.assert_true(wrong.finish(pos) is _LedgerOrder)
    end
    for n in [as U64: 1; 3].values() do
      let interval = _LedgerInterval(7, 56)
      _CheckInterval.added(h, interval.add(1, 0, 1, []), 0)
      h.assert_true(interval.add(2, 0, n, [])._2 is _LedgerOrder)
    end
    let head = f.second(b where pos = 10)
    let done = _RestoreLedger(b, 2, head, None) as _LedgerState
    for pos in [as U64: 10; 11].values() do
      let r = f.second(b, 2, 3, 10, head.digest, pos)
      h.assert_true(r.valid())
      h.assert_false(r.follows(head))
      h.assert_true(done.prepare(2, r) is _LedgerExhausted)
      let next = _RestoreLedger(b, 2, head, _LedgerPrepared(r))
      h.assert_true(next is _LedgerInvalid)
    end

class \nodoc\ iso _TestLedgerEndRecovery is pt.UnitTest
  fun name(): String => "ledger/terminal/recovery"

  fun apply(h: pt.TestHelper) ? =>
    _run(h, [], "0\n")?
    _run(h, ["".array()], "1\nrecord 1 0 1 -\n")?
    _run(
      h,
      ["a".array(); "a".array()],
      "2\nrecord 1 0 1 61\nrecord 2 0 2 61\n")?

  fun _run(h: pt.TestHelper, payloads: Array[_Bytes] val, records: String) ? =>
    let d = _ReceiverFixture.root(h)?
    let root = _ReceiverFixture.root(h)?
    let b = _History(d)?.binding
    let first = _Live.empty(_Live.ready(d, 1)?, 7)?
    let data = first.state.head as _LedgerReceipt
    let prefix = "interval 1 1 7 0\n"
    let old: String = _Printed.header("7") + prefix + "end 7\n"
    h.assert_eq[String](old, _Printed.read(h, d, root)?)
    let pending = _prepare(first, data, payloads)?
    h.assert_eq[String](old, _Printed.read(h, d, root)?)
    pending.dispose()
    // Selecting DATA aborts the first preparation at the same position.
    let retry = _Live.ready(d, 2, data)?
    let next = _prepare(retry, data, payloads)?
    let final = next.receipt
    next.dispose()
    // Selecting the terminal receipt commits the second preparation.
    let done = _Live.ready(d, 3, final)?
    h.assert_true(_LedgerRecovery(done.state, b, 3, data) is _LedgerDiverged)
    h.assert_true(done.begin(_LedgerRequest(b, 3, 3), 100) is _LedgerExhausted)
    let expected: String =
      "snapshot 2 72656365697665722d31323334353637 7\n" +
        "binding 6c696e656167652d4142434445464748 696e00 646f6e65\n" +
        prefix + "interval 2 2 7 " + records + "end 7\n"
    h.assert_eq[String](expected, _Printed.read(h, d, root)?)
    _Live.ready(d, 4, final)?.dispose()
    h.assert_eq[String](expected, _Printed.read(h, d, root)?)

  fun _prepare(
    ready: _ReadyLedger,
    prior: _LedgerReceipt,
    payloads: Array[_Bytes] val)
    : _PreparedLedger ?
  =>
    let b = prior.binding
    let epoch = ready.state.fence
    let receipt = _Live.seal(b, epoch, prior, 0, 7, payloads)?
    let key = _Live.request(receipt)
    let wire = _LiveWire(_ReceiverWire(b, epoch)?)
    let w = _Live.start(ready, key)?
    for (index, bytes) in payloads.pairs() do
      let n = index.u64() + 1
      let raw = _Join(wire.data(key, n, 0, n, [bytes])?)
      let r = wire.request(raw.trim(4))? as _ReceiverData
      w.add(r.request, r.sequence, r.frame, r.ordinal, [r.body]) as None
    end
    let msg = _Join(wire.prepare(key, receipt)?)
    let vote = wire.request(msg.trim(4))? as _ReceiverPrepare
    w.prepare(key, vote.receipt) as _PreparedLedger

class \nodoc\ iso _TestLedgerEndImages is pt.UnitTest
  fun name(): String => "ledger/terminal/images"

  fun apply(h: pt.TestHelper) ? =>
    let spec = _PairFixture.counters()?.right
    let saved = _PairFixture.epoch(spec)
    let b = spec.binding(saved.cluster_id)?
    let prev = _Live.seal(b, 6, None, 7, 7, [])?
    let prior = _WorkerDecision.checkpoint(b, 7, prev)
    for pos in [as U64: 7; 8].values() do
      let receipt = _Live.seal(b, 7, prev, 0, pos, [])?
      let vote = _TestCommittedFixture.prepared(prior, receipt)
      h.assert_eq[Bool](
        pos == 8, _CommittedImage._agrees_with(b, prior, vote, pos))
      let out = _CaptureImage
      let writer = _ImageWriter(out, spec.limits, crypto.Digest.sha256()?)
      let request = _CoordPrepare(7, 2, pos)
      writer._header_pair(spec, saved.cluster_id, request, receipt) as None
      let reader = _ImageReader(_ReadImage(out.data()), spec.limits, None)
      let result = reader._header_pair(spec, saved)
      if pos == 7 then h.assert_true(result is _ImageInvalid)
      else _LedgerFixture.check(h, receipt, result as _LedgerReceipt)
      end
    end

class \nodoc\ iso _TestTerminalIdentity is pt.UnitTest
  fun name(): String => "ledger/terminal/identity"

  fun apply(h: pt.TestHelper) ? =>
    let d = _ReceiverFixture.root(h)?
    let history = _History(d)?
    history.add(3, 7, 7, ["a".array()])?
    history.add(3, 0, 7, ["a".array()])?
    history.publish(2)?
    let text = _Printed.read(h, d, _ReceiverFixture.root(h)?)?
    h.assert_true(text.contains("interval 3 1 7 1\nrecord 1 7 1 61\n"))
    h.assert_true(text.contains("interval 3 2 7 1\nrecord 1 0 1 61\n"))
    _CoordApp.write_raw(history.file(3)?, "extra")?
    _DriveWriter(h, d).reject("unexpected promotion")?
