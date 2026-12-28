use pt = "pony_test"

class \nodoc\ _TestDestination
  let h: pt.TestHelper
  let s: _TestListenerHost
  let owner: _PairListenerOwner
  let io: _TestPublishProbe
  let client: _TestOutputPair
  let left: _TestPairDisk
  let right: _TestPairDisk
  var source: (_WaitingConnector | _PairConnector | None) = None
  var sequence: U64 = 0
  var last: (_OutputTurn | None) = None
  embed records: Array[(U64, String)] = Array[(U64, String)]

  new create(
    h': pt.TestHelper,
    index: USize = 0,
    old: (_TestReconciliationFixture | _TestPairRoots | None) = None,
    fault: String = "",
    epoch: U64 = 8)
    ?
  =>
    h = h'
    let store =
      match old
      | let f: _TestReconciliationFixture =>
        left = f.c
        right = f.l
        f.store
      | let f: _TestPairRoots =>
        left = f.c
        right = f.l
        f.store
      else
        let roots = _TestPairRoots(h, index)?
        left = roots.c
        right = roots.l
        roots.store
      end
    client = _TestOutputPair(h, store, epoch, 4096)?
    io = _TestPublishProbe(h, right.dir, fault, "prepare-", "pair.lock")
    let verified = right.run(io)? as _VerifiedPairStore
    s = _TestListenerHost(h)
    owner = _PairListenerOwner(s, _WatchStub, verified, 1, 1)
    s.owner = owner

  fun ref dispose() =>
    owner.fail("done")
    owner.settled(h, _OutputCancelled)
    client.dispose()
    match source
    | let w: _WaitingConnector => w.dispose()
    | let c: _PairConnector => c.dispose()
    end

  fun ref feed(msg: _ToListener) ? =>
    let data = _Join(_PairConnectorCodec.encode(msg)?)
    owner.receive(recover iso data.clone() end)

  fun ref negotiate(
    delay: Bool = false,
    wrong: Bool = false,
    refuse: Bool = false)
    ?
  =>
    if delay then s.mode = "delay" end
    if refuse then s.mode = "refuse" end
    owner.start()
    if refuse then
      h.assert_eq[USize](0, s.sent.size())
      s.mode = "inline"
      owner.writable()
      h.assert_eq[USize](1, s.sent.size())
    end
    let summary = s.reply()? as _PairSummary
    let connector = left.run()? as _VerifiedPairStore
    let r = connector.reserve(summary) as _ReservedPair
    feed(_CoordBusy(0, 0))?
    feed(r.message)?
    if delay then
      h.assert_eq[USize](0, s.sent.size())
      owner.sent_id(s.id)
    end
    let accepted = s.reply()? as _PairReady
    _TestEpoch.disk(h, right, 8, 0)?
    let a = r.confirm(accepted) as _ConfirmedPair
    let x = _TestActivate(a.activate())? as _RestoredConnector
    let waiting = x.authorize() as _WaitingConnector
    source = waiting
    feed(_CoordBusy(8, 0))?
    if refuse then s.mode = "refuse" end
    if wrong then
      let bad = _PairProposal("other", r.message.recover_msg)
      feed(_PairAuthorization(bad))?
    else feed(waiting.message)?
    end
    if delay then
      h.assert_true(s.task is None)
      s.mode = "inline"
      owner.sent_id(s.id)
    end

  fun ref activate() ? =>
    h.assert_true(s.decision is None)
    h.assert_true(s.task isnt None)
    s.tick(8, 0)?
    s.run()?
    h.assert_true(s.decision isnt None)
    h.assert_eq[USize](0, s.sent.size())

  fun ref ready(): _OutputTurn ? =>
    let d = s.decision as _WorkerDecision
    let hello = client.send(client.peer.worker.start(d))? as _ReceiverOffer
    let resolve = client.peer.respond(hello.chunks, true)?
    _OutputTurn(client.answer(resolve)? as _OutputReady)

  fun ref progress(turn: _OutputTurn) =>
    last = turn
    owner.output(h, turn)

  fun ref connect(delay: Bool = false) ? =>
    negotiate(delay)?
    activate()?
    let turn = ready()?
    owner.output(s.target, turn)
    h.assert_eq[USize](0, s.sent.size())
    progress(turn)
    let reply = s.reply()? as _PairReconciled
    let w = source as _WaitingConnector
    source = _PairConnector(w.accept(reply) as _ReconciledConnector)?

  fun ref input(text: String, pulse: Bool = false) ? =>
    let c = source as _PairConnector
    var action = c.start(text.array())
    var steps: USize = 0
    while steps < 64 do
      steps = steps + 1
      match \exhaustive\ action
      | let chunks: Array[ByteSeq] val =>
        let bytes = _Join(chunks)
        owner.receive(recover iso bytes.clone() end)
        records_for_transfer(pulse)?
        sequence = sequence + 1
        let credit = s.reply()? as _CoordCredit
        h.assert_eq[U64](sequence, credit.sequence)
        feed(_CoordBusy(8, sequence))?
        action = c.credit(credit)
      | _WorkerPending => action = c.resume()
      | let _: _WorkerIdle => return
      | let err: String => h.fail(err); error
      end
    end
    error

  fun ref records_for_transfer(pulse: Bool = false) ? =>
    s.run()?
    while s.target.commands.size() > 0 do
      let r = s.target.commands.shift()? as _WorkerRecord
      h.assert_true(r.turn is last)
      records.push((r.frame, String.from_array(_Join(r.chunks))))
      h.assert_eq[USize](0, s.sent.size())
      if pulse then s.tick(8, sequence)? end
      let msg = client.peer.worker.record(r.frame, r.chunks)
      progress(_OutputTurn(client.answer(msg)? as _OutputCredited))
      s.run()?
    end

  fun ref prepare() ? =>
    let c = source as _PairConnector
    feed(c.prepare() as _CoordPrepare)?
    vote()?

  fun ref vote() ? =>
    let p = s.target.commands.shift()? as _WorkerPrepare
    h.assert_true(p.turn is last)
    let ballot = client.peer.worker.prepare(p.cp, p.position)
    h.assert_eq[USize](0, s.sent.size())
    progress(_OutputTurn(client.answer(ballot)? as _OutputPrepared))
    h.assert_true(s.task isnt None)
    h.assert_eq[USize](0, s.sent.size())

  fun ref checkpoint() ? =>
    let c = source as _PairConnector
    prepare()?
    s.tick(8, sequence)?
    s.run()?
    c.prepared(s.reply()? as _CoordPrepared) as _StepProgress
    var steps: USize = 0
    while steps < 64 do
      steps = steps + 1
      match c.step()
      | let commit: _CoordCommit =>
        feed(commit)?
        promote()?
        c.committed(s.reply()? as _CoordCommitted) as U64
        return
      | let err: String => h.fail(err); error
      end
    end
    error

  fun ref promote() ? =>
    let k = s.target.commands.shift()? as _WorkerCommit
    h.assert_true(k.turn is last)
    let msg = client.peer.worker.commit(k.decision)
    h.assert_eq[USize](0, s.sent.size())
    progress(_OutputTurn(client.answer(msg)? as _OutputCommitted))

  fun ref finish() ? =>
    let c = source as _PairConnector
    feed(c.finish() as _CoordEnd)?
    complete_output()?

  fun ref complete_output() ? =>
    let cmd = s.target.commands.shift()? as _WorkerFinish
    h.assert_true(cmd.turn is last)
    s.tick(client.peer.epoch, sequence)?
    let confirm = client.answer(client.peer.worker.finish(cmd.position))?
    client.send(confirm)? as _ReceiverConfirmed
    client.peer.worker.sent() as _OutputClose
    h.assert_eq[USize](0, s.sent.size())

  fun ref drain(position: U64) ? =>
    finish()?
    let c = source as _PairConnector
    owner.settled(h, _OutputFinished)
    let endp = s.reply()? as _CoordDrained
    s.close_now = false
    feed(c.drained(endp) as _CoordConfirm)?
    h.assert_eq[USize](1, s.closes)
    held()
    owner.closed()
    h.assert_eq[U64](position, result()? as U64)

  fun ref held() =>
    h.assert_eq[USize](0, s.results.size())
    h.assert_true(right.open() is _StoreLocked)

  fun ref result(): _PairResult ? =>
    h.assert_eq[USize](1, s.results.size())
    (right.run()? as _VerifiedPairStore).dispose()
    s.results(0)?
