use files = "files"

class \nodoc\ _TestSessionFixture
  let dir: files.FilePath
  let h: _SnapCheck
  embed io: _ResolutionProbe
  embed worker: _ReceiverWire
  embed live: _LiveWire
  let quota: U64
  embed sink: _ReceiverSession

  new create(
    h': _SnapCheck,
    history: _History,
    epoch: U64 = 3,
    quota': U64 = 59,
    binding: (_LedgerBinding | None) = None)
    ?
  =>
    dir = history.dir
    h = h'
    io = _ResolutionProbe(dir)
    let owner =
      match binding
      | let b: _LedgerBinding => b
      else history.binding
      end
    worker = _ReceiverWire(owner, epoch)?
    live = _LiveWire(worker)
    quota = quota'
    sink = _ReceiverSession(_Resolution.open(dir, io)?, quota)

  fun _body(chunks: Array[ByteSeq] val): _Bytes ? =>
    let parser = _Frames(_ReceiverProtocol.reply())
    for part in chunks.values() do parser.append(part) end
    let result = parser.next() as _Bytes
    h.assert_true(parser.empty())
    result

  fun ref send(chunks: Array[ByteSeq] val, wait: _ReceiverWait): _Bytes ? =>
    let result = sink.request(_Join(chunks).trim(4)) as _ReceiverOffer
    h.assert_is[_ReceiverWait](wait, result.after)
    h.assert_true(_WriterFixture.held(dir))
    _body(result.chunks)?

  fun ref hello(head: (_LedgerReceipt | None) = None, next: _LedgerNext = None)
    ?
  =>
    let raw = send(worker.hello()?, _AwaitDecision)?
    let report = worker.reply(raw)? as _ReceiverState
    h.assert_eq[U64](quota, report.quota)
    _CheckManifest.check(
      h, worker.binding, worker.session, head, next, report.state)?
    h.assert_true(io.completed("fence-publish"))
    io.reset()

  fun decision(head: (_LedgerReceipt | None)): Array[ByteSeq] val ? =>
    let b = worker.binding
    let session = worker.session
    let evidence =
      match \exhaustive\ head
      | None => _WorkerDecision.genesis(b, session)
      | let r: _LedgerReceipt => _WorkerDecision.checkpoint(b, session, r)
      end
    worker.resolve(evidence)?

  fun ref resolve(head: (_LedgerReceipt | None) = None) ? =>
    let raw = send(decision(head)?, _AwaitLive)?
    let ready = worker.reply(raw)? as _ReceiverReady
    _check(head, ready.head)?

  fun ref start() ? =>
    hello()?
    resolve()?
    io.idle(h)

  fun ref data(
    k: _LedgerRequest,
    n: U64,
    frame: U64,
    ordinal: U64,
    chunks: Array[ByteSeq] val)
    ?
  =>
    let raw = send(live.data(k, n, frame, ordinal, chunks)?, _AwaitLive)?
    let credit = live.reply(raw)? as _ReceiverCredit
    _LiveFixture.key(h, k, credit.request)
    h.assert_eq[U64](n, credit.sequence)
    h.assert_true(io.completed("attempt-record"))
    io.reset()

  fun ref prepare(r: _LedgerReceipt, retry: Bool = false) ? =>
    let k = _Live.request(r)
    let raw = send(live.prepare(k, r)?, _AwaitCommit)?
    let vote = live.reply(raw)? as _ReceiverYes
    _LiveFixture.key(
      h,
      _LedgerRequest(worker.binding, k.session, k.cp_id),
      vote.request)
    _LedgerFixture.check(h, r, vote.receipt)
    if retry then io.idle(h)
    else h.assert_true(io.completed("prepare-publish"))
    end
    io.reset()

  fun ref commit(r: _LedgerReceipt, retry: Bool = false) ? =>
    let raw = send(live.commit(_Live.decision(r)?)?, _AwaitLive)?
    let answer = live.reply(raw)? as _ReceiverCommitted
    _LiveFixture.key(h, _Live.request(r), answer.request)
    _LedgerFixture.check(h, r, answer.receipt)
    if retry then io.idle(h)
    else h.assert_true(io.completed("head-publish"))
    end
    io.reset()

  fun state(head: (_LedgerReceipt | None)): _LedgerState ? =>
    _RestoreLedger(worker.binding, worker.session, head, None) as _LedgerState

  fun ref finish(head: (_LedgerReceipt | None)) ? =>
    io.reset()
    let raw = send(live.finish(state(head)?)?, _AwaitConfirmation)?
    let answer = live.reply(raw)? as _ReceiverDrained
    _check(head, answer.head)?
    io.idle(h)

  fun ref drain(head: (_LedgerReceipt | None) = None) ? =>
    finish(head)?
    let confirm = _Join(live.confirm(state(head)?)?)
    h.assert_true(sink.request(confirm.trim(4)) is _ReceiverConfirmed)
    retired()?

  fun _check(expected: (_LedgerReceipt | None), got: (_LedgerReceipt | None))
    ?
  =>
    match \exhaustive\ expected
    | None => h.assert_true(got is None)
    | let r: _LedgerReceipt =>
      _LedgerFixture.check(h, r, got as _LedgerReceipt)
    end

  fun ref reject(
    chunks: Array[ByteSeq] val,
    expected: _ReceiverReason,
    silent: Bool = false)
    : String ?
  =>
    let err = sink.request(_Join(chunks).trim(4)) as _ReceiverFailure
    h.assert_is[_ReceiverReason](expected, err.reason, err.detail)
    if silent then
      h.assert_true(err.rejection is None)
    else
      let body = _body(err.rejection as Array[ByteSeq] val)?
      let answer = worker.reply(body)? as _ReceiverReject
      h.assert_is[_ReceiverReason](expected, answer.reason, err.detail)
    end
    h.assert_false(_WriterFixture.held(dir))
    err.detail

  fun ref retired() ? =>
    let reopened = _Resolution.open(dir)?
    io.reset()
    h.assert_true(sink.request(_Join(worker.hello()?).trim(4)) is _LedgerClosed)
    sink.dispose()
    sink.dispose()
    io.idle(h)
    h.assert_true(_WriterFixture.held(dir))
    reopened.dispose()
