use pt = "pony_test"

class \nodoc\ _TestOutputPair
  let h: pt.TestHelper
  let store: _History
  embed peer: _TestOutputFixture
  embed io: _ResolutionProbe
  embed receiver: _ReceiverSession

  new create(
    h': pt.TestHelper,
    store': _History,
    epoch: U64,
    quota: U64 = 88)
    ?
  =>
    h = h'
    store = store'
    peer = _TestOutputFixture(h, epoch, U64.max_value(), store.binding)?
    io = _ResolutionProbe(store.dir)
    receiver = _ReceiverSession(_Resolution.open(store.dir, io)?, quota)

  fun ref dispose() =>
    receiver.dispose()
    peer.worker.dispose()

  fun ref send(action: _OutputAction): _ReceiverOutcome ? =>
    receiver.request(peer.packet(action, _ReceiverProtocol.hello())?)

  fun ref answer(action: _OutputAction): _OutputAction ? =>
    let result = send(action)? as _ReceiverOffer
    peer.respond(result.chunks)?

  fun ref resolve(saved: (_LedgerReceipt | None)): _OutputAction ? =>
    let decision = peer.decision(saved)?
    let offer = send(peer.worker.start(decision))? as _ReceiverOffer
    peer.respond(offer.chunks, true)?

  fun ref start(saved: (_LedgerReceipt | None) = None) ? =>
    let ok = answer(resolve(saved)?)? as _OutputReady
    peer.same(saved, ok.state.head)

  fun ref data(split: Bool, first_only: Bool = false) ? =>
    let w = peer.worker
    h.assert_true(answer(w.record(2, []))? is _OutputCredited)
    if first_only then return end
    let chunks: Array[ByteSeq] val =
      if split then ["a"; ""; "bc"] else ["abc"] end
    h.assert_true(answer(w.record(2, chunks))? is _OutputCredited)
    h.assert_true(answer(w.record(5, ["z"]))? is _OutputCredited)

  fun ref vote(): _ReceiverOffer ? =>
    send(peer.worker.prepare(1, 7))? as _ReceiverOffer

  fun ref prepared(msg: _ReceiverOffer): _LedgerReceipt ? =>
    let event = peer.respond(msg.chunks)? as _OutputPrepared
    let s =
      _Segment.sealer(store.binding, peer.epoch, None, 88) as _SegmentSealer
    s.add(1, 2, 1, []) as None
    s.add(2, 2, 2, ["abc"]) as None
    s.add(3, 5, 1, ["z"]) as None
    _LedgerFixture.check(h, s.finish(7) as _LedgerReceipt, event.receipt)
    _LedgerFixture.copy(event.receipt)?

  fun ref drain() ? =>
    let confirm = answer(peer.worker.finish(7))?
    h.assert_true(send(confirm)? is _ReceiverConfirmed)
    h.assert_true(peer.worker.sent() is _OutputClose)
    peer.retired()?

  fun ref reject(
    outcome: _ReceiverOutcome,
    op: String,
    reason: _ReceiverReason)
    ?
  =>
    let failure = outcome as _ReceiverFailure
    let bytes = peer.body(failure.rejection as Array[ByteSeq] val)?
    let e = peer.failed(peer.worker.reply(bytes), op)?
    h.assert_true((e.cause as _ReceiverReject).reason is reason)
    h.assert_eq[U64](1, e.checkpoint as U64)

  fun count(event: String): USize =>
    var n: USize = 0
    for name in io.done.values() do
      if name == event then n = n + 1 end
    end
    n

  fun visible(epoch: U64) ? =>
    let probe = _SnapshotProbe
    let snapshot = _LedgerSnapshot(store.dir, probe)
    try
      let pull = _PullSnapshot(h, snapshot, probe)
      let hdr = pull() as _SnapshotHeader
      h.assert_true(store.binding.matches(hdr.binding as _LedgerBinding))
      if epoch == 0 then h.assert_eq[U64](0, hdr.position)
      else
        h.assert_eq[U64](7, hdr.position)
        let i = pull() as _SnapshotInterval
        h.assert_eq[U64](epoch, i.epoch)
        h.assert_eq[U64](1, i.cp_id)
        h.assert_eq[U64](7, i.position)
        h.assert_eq[U64](3, i.count)
        _read(pull, 1, 2, 1, "")?
        _read(pull, 2, 2, 2, "abc")?
        _read(pull, 3, 5, 1, "z")?
      end
      h.assert_true(pull() is _SnapshotEnd)
      pull.retired()
    else error
    then snapshot.dispose()
    end

  fun _read(
    pull: _PullSnapshot,
    sequence: U64,
    frame: U64,
    ordinal: U64,
    text: String)
    ?
  =>
    let r = pull() as _ProvisionalRecord
    h.assert_eq[U64](sequence, r.sequence)
    h.assert_eq[U64](frame, r.frame)
    h.assert_eq[U64](ordinal, r.ordinal)
    h.assert_array_eq[U8](text.array(), r.payload)
