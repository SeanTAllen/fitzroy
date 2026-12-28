class \nodoc\ _TestOutputFixture
  let h: _SnapCheck
  let b: _LedgerBinding
  let epoch: U64
  embed wire: _ReceiverWire
  embed live: _LiveWire
  embed worker: _OutputSession
  var order: U64

  new create(
    h': _SnapCheck,
    epoch': U64 = 5,
    order': U64 = 0,
    binding: (_LedgerBinding | None) = None)
    ?
  =>
    h = h'
    b =
      match binding
      | let custom: _LedgerBinding => custom
      else _SegmentFixture.binding()?
      end
    epoch = epoch'
    wire = _ReceiverWire(b, epoch)?
    live = _LiveWire(wire)
    let copy = _LedgerBinding(b.receiver, b.lineage, b.stream, b.schema)?
    worker = _OutputSession(_ReceiverWire(copy, epoch)?)
    order = order'

  fun body(chunks: Array[ByteSeq] val, limit: USize = _ReceiverProtocol.reply())
    : _Bytes ?
  =>
    let parser = _Frames(limit)
    for part in chunks.values() do parser.append(part) end
    let result = parser.next() as _Bytes
    h.assert_true(parser.empty())
    result

  fun packet(
    action: _OutputAction,
    limit: USize = _ReceiverProtocol.request_live())
    : _Bytes ?
  =>
    body((action as _OutputOffer).chunks, limit)?

  fun ref respond(chunks: Array[ByteSeq] val, more: Bool = false)
    : _OutputAction ?
  =>
    let bytes = body(chunks)?
    h.assert_true(worker.readable())
    let first = (order and 1) != 0
    order = order >> 1
    let next =
      if first then
        h.assert_true(worker.reply(bytes) is None)
        h.assert_false(worker.readable())
        worker.sent()
      else
        h.assert_true(worker.sent() is None)
        h.assert_true(worker.readable())
        worker.reply(bytes)
      end
    h.assert_eq[Bool](more, worker.readable())
    next

  fun state(
    head: (_LedgerReceipt | None) = None,
    next: _LedgerNext = None)
    : _LedgerState ?
  =>
    _RestoreLedger(b, epoch, head, next) as _LedgerState

  fun decision(head: (_LedgerReceipt | None)): _WorkerDecision ? =>
    match \exhaustive\ head
    | None => _WorkerDecision.genesis(b, epoch)
    | let r: _LedgerReceipt =>
      _WorkerDecision.checkpoint(b, epoch, _LedgerFixture.copy(r)?)
    end

  fun ref hello(head: (_LedgerReceipt | None) = None) ? =>
    h.assert_false(worker.readable())
    let offer = worker.start(decision(head)?) as _OutputOffer
    if (epoch == 5) and b.matches(_SegmentFixture.binding()?) then
      h.assert_array_eq[U8](_GreetingFixture.hello(), _Join(offer.chunks))
    end
    let w = _ReceiverWire.open(packet(offer, _ReceiverProtocol.hello())?)?
    h.assert_true(w.binding.matches(b))
    h.assert_eq[U64](epoch, w.session)

  fun ref resolve(
    saved: _LedgerState,
    head: (_LedgerReceipt | None),
    quota: U64)
    ?
  =>
    let offer = respond(wire.state(saved, quota)?, true)?
    let proof = wire.decision(packet(offer, _ReceiverProtocol.decision())?)?
    same(head, proof.receipt)

  fun same(expected: (_LedgerReceipt | None), got: (_LedgerReceipt | None)) =>
    match (expected, got)
    | (let a: _LedgerReceipt, let r: _LedgerReceipt) =>
      _LedgerFixture.check(h, a, r)
    | (None, None) => None
    else h.fail("different ledger heads")
    end

  fun ref ready(head: (_LedgerReceipt | None), quota: U64): _OutputReady ? =>
    let ok = respond(wire.ready(state(head)?)?)? as _OutputReady
    h.assert_eq[U64](epoch, ok.state.fence)
    h.assert_true(ok.state.binding.matches(b))
    h.assert_true(ok.state.next is None)
    h.assert_eq[U64](quota, ok.quota)
    same(head, ok.state.head)
    ok

  fun ref start(head: (_LedgerReceipt | None) = None, quota: U64 = 59)
    : _OutputReady ?
  =>
    hello(head)?
    resolve(state(head)?, head, quota)?
    ready(head, quota)?

  fun ref data(
    cp: U64,
    seq: U64,
    frame: U64,
    ordinal: U64,
    chunks: Array[ByteSeq] val)
    ?
  =>
    let offer = worker.record(frame, chunks) as _OutputOffer
    var i = chunks.size()
    var end' = offer.chunks.size()
    while i > 0 do
      i = i - 1
      let part = chunks(i)?
      if part.size() > 0 then
        end' = end' -? 1
        h.assert_true(part is offer.chunks(end')?)
      end
    end
    let r = live.request(packet(offer)?)? as _ReceiverData
    let k = _LedgerRequest(b, epoch, cp)
    _LiveFixture.key(h, k, r.request)
    h.assert_eq[U64](seq, r.sequence)
    h.assert_eq[U64](frame, r.frame)
    h.assert_eq[U64](ordinal, r.ordinal)
    h.assert_array_eq[U8](_Join(chunks), r.body)
    h.assert_true(respond(live.credit(k, seq)?)? is _OutputCredited)

  fun ref prepare(r: _LedgerReceipt) ? =>
    let offer = worker.prepare(r.cp_id, r.position)
    let request = live.request(packet(offer)?)? as _ReceiverPrepare
    let k = _LedgerRequest(b, epoch, r.cp_id)
    _LiveFixture.key(h, k, request.request)
    _LedgerFixture.check(h, r, request.receipt)
    let vote = respond(live.yes(k, r)?)? as _OutputPrepared
    _LedgerFixture.check(h, r, vote.receipt)

  fun ref commit(r: _LedgerReceipt): _OutputReady ? =>
    let offer = worker.commit(_Live.decision(r)?)
    let request = live.request(packet(offer)?)? as _LiveCommit
    let k = _LedgerRequest(b, epoch, r.cp_id)
    _LiveFixture.key(h, k, request.request)
    _LedgerFixture.check(h, r, request.receipt)
    let ack = respond(live.committed(k, r)?)? as _OutputCommitted
    _LedgerFixture.check(h, r, ack.receipt)
    same(r, ack.ready.state.head)
    ack.ready

  fun ref drain(head: (_LedgerReceipt | None) = None) ? =>
    let s = state(head)?
    let pos: U64 =
      match head
      | let r: _LedgerReceipt => r.position
      else 0
      end
    let request = live.request(packet(worker.finish(pos))?)? as _ReceiverEnd
    same(head, request.head)
    let offer = respond(live.drained(s)?)?
    let confirm = live.request(packet(offer)?)? as _ReceiverConfirm
    same(head, confirm.head)
    h.assert_true(worker.sent() is _OutputClose)
    retired()?

  fun ref failed(result: _OutputAction, op: String): _OutputFailure ? =>
    let failure = result as _OutputFailure
    h.assert_eq[String](op, failure.operation)
    retired()?
    failure

  fun ref retired() ? =>
    h.assert_false(worker.readable())
    h.assert_true(worker.sent() is _LedgerClosed)
    h.assert_true(worker.reply([]) is _LedgerClosed)
    h.assert_true(worker.record(1, []) is _LedgerClosed)
    h.assert_true(worker.prepare(1, 1) is _LedgerClosed)
    let r = _LedgerFixture.first(b, epoch)
    h.assert_true(worker.commit(_Live.decision(r)?) is _LedgerClosed)
    h.assert_true(worker.finish(0) is _LedgerClosed)
    h.assert_true(worker.start(decision(None)?) is _LedgerClosed)
    worker.dispose()
