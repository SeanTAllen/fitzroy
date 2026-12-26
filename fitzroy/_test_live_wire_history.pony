use pt = "pony_test"

class \nodoc\ iso _TestLiveWireHistory is pt.UnitTest
  fun name(): String => "ledger/wire/live/transcript"

  fun apply(h: pt.TestHelper) ? =>
    let f = _SegmentFixture
    let b = f.binding()?
    let first = _Segment.sealer(b, 1, None, 0) as _SegmentSealer
    let filtered = first.finish(10) as _LedgerReceipt
    _exchange(h, filtered, None, 0, f.filtered())?
    _exchange(h, f.seal(b)?, f.prior(b), 88, f.bytes())?

  fun _exchange(
    h: pt.TestHelper,
    r: _LedgerReceipt,
    prior: (_LedgerReceipt | None),
    quota: U64,
    expected: _Bytes)
    ?
  =>
    let k = _LedgerRequest(r.binding, r.epoch, r.cp_id)
    let conn = _ReceiverWire(k.binding, k.session)?
    let peer = _ReceiverWire.open(_Join(conn.hello()?).trim(4))?
    let b = peer.binding
    h.assert_true(b isnt k.binding)
    let worker = _LiveWire(conn)
    let sink = _LiveWire(peer)
    let out = _CaptureImage
    let writer =
      _Segment.writer(out, b, peer.session, prior, quota) as _SegmentWriter
    if prior isnt None then
      let base = _SegmentFixture.base()
      let records: Array[Array[ByteSeq] val] val =
        [["a"; [as U8: 0; 255]]; []; ["q"]]
      for (i, chunks) in records.pairs() do
        let seq = i.u64() + 1
        let frame = if seq == 3 then base + 5 else base + 2 end
        let ordinal: U64 = if seq == 2 then 2 else 1 end
        let raw = _Join(worker.data(k, seq, frame, ordinal, chunks)?)
        let d = sink.request(raw.trim(4))? as _ReceiverData
        writer.add(d.sequence, d.frame, d.ordinal, [d.body]) as None
        let credit = _Join(sink.credit(d.request, d.sequence)?)
        let c = worker.reply(credit.trim(4))? as _ReceiverCredit
        _LiveFixture.key(h, k, c.request)
        h.assert_eq[U64](seq, c.sequence)
      end
    end
    let prepare = _Join(worker.prepare(k, r)?)
    let p = sink.request(prepare.trim(4))? as _ReceiverPrepare
    let saved = writer.finish(p.receipt) as _LedgerReceipt
    _LedgerFixture.check(h, r, saved)
    h.assert_array_eq[U8](expected, out.data())
    let pending =
      _RestoreLedger(b, peer.session, prior, _LedgerPrepared(saved))
        as _LedgerState
    let vote = _Join(sink.yes(p.request, saved)?)
    let y = worker.reply(vote.trim(4))? as _ReceiverYes
    _LiveFixture.key(h, k, y.request)
    _LedgerFixture.check(h, r, y.receipt)
    let commit = _Join(worker.commit(_LiveCommit(k, r))?)
    let decision = sink.request(commit.trim(4))? as _LiveCommit
    h.assert_true(decision.check(pending, saved) is None)

    let changed =
      _LedgerReceipt(
        r.binding,
        r.epoch,
        r.cp_id,
        r.base,
        r.previous,
        r.position,
        r.count,
        _LedgerFixture.bytes(1))
    let raw' = _Join(worker.commit(_LiveCommit(k, changed))?)
    let other = sink.request(raw'.trim(4))? as _LiveCommit
    h.assert_true(other.check(pending, saved) is _LedgerConflict)
    let state = pending.commit(peer.session, decision.receipt) as _LedgerState
    let ack = _Join(sink.committed(decision.request, saved)?)
    let answer = worker.reply(ack.trim(4))? as _ReceiverCommitted
    _LiveFixture.key(h, k, answer.request)
    _LedgerFixture.check(h, r, answer.receipt)
    let local = _RestoreLedger(k.binding, k.session, r, None) as _LedgerState
    let ending = _Join(worker.finish(local)?)
    let last = sink.request(ending.trim(4))? as _ReceiverEnd
    _LedgerFixture.check(h, saved, last.head as _LedgerReceipt)
    let drained = _Join(sink.drained(state)?)
    let done = worker.reply(drained.trim(4))? as _ReceiverDrained
    _LedgerFixture.check(h, r, done.head as _LedgerReceipt)
    let confirm = _Join(worker.confirm(local)?)
    let final' = sink.request(confirm.trim(4))? as _ReceiverConfirm
    _LedgerFixture.check(h, saved, final'.head as _LedgerReceipt)
