use pt = "pony_test"

class \nodoc\ _TestListenerRun
  let h: pt.TestHelper
  let epoch: U64
  let disk: _TestPairDisk
  let io: _TestPublishProbe
  let client: _TestOutputPair
  let worker: _PairListener
  let source: (_Driver | _PairConnector)
  var turn: _OutputTurn
  var sequence: U64 = 0
  embed records: Array[(U64, String)] = Array[(U64, String)]

  new create(
    h': pt.TestHelper,
    index: USize = 6,
    fault: String = "",
    prefix: String = "prepare-",
    epoch': U64 = 8,
    saved: (_TestReconciliationFixture | _TestPairRoots | None) = None)
    ?
  =>
    h = h'
    epoch = epoch'
    (let a, let b, let store) =
      match saved
      | let old: _TestReconciliationFixture =>
        disk = old.l
        io = _TestPublishProbe(h, disk.dir, fault, prefix, "pair.lock")
        (let x, let y) = old.activate(epoch, io)?
        (x, y, old.store)
      else
        let roots =
          match saved
          | let pair: _TestPairRoots => pair
          else _TestPairRoots(h, index, epoch)?
          end
        disk = roots.l
        io = _TestPublishProbe(h, disk.dir, fault, prefix, "pair.lock")
        let active_pair = _TestActivation(roots.c, disk, roots.io, io)?
        (let x, let y) =
          active_pair.activate(h, epoch, roots.head, roots.digest)?
        (x, y, roots.store)
      end
    let w = a.authorize() as _WaitingConnector
    let auth = _TestPairWire.request(w.message)? as _PairAuthorization
    let l = b.reconcile(auth) as _ReconcilingListener
    client = _TestOutputPair(h, store, epoch, 4096)?
    let hello = client.send(client.peer.worker.start(l.decision))?
      as _ReceiverOffer
    let resolve = client.peer.respond(hello.chunks, true)?
    turn = _OutputTurn(client.answer(resolve)? as _OutputReady)
    let active = l.output(turn) as _ReconciledListener
    let reply = _TestPairWire.reply(active.reply)? as _PairReconciled
    let peer = w.accept(reply) as _ReconciledConnector
    source =
      match saved
      | let _: _TestPairRoots =>
        let connector = _PairConnector(peer)?
        try
          _PairConnector(peer)?
          h.fail("reused connector handoff")
        end
        peer.dispose()
        connector
      else
        (let d, let driver) = peer.take()?
        d.dispose()
        consume driver
      end
    worker = _PairListener(active)?
    try
      _PairListener(active)?
      h.fail("reused handoff")
    end
    active.dispose()
    h.assert_true(disk.open() is _StoreLocked)

  fun ref dispose(held: Bool = true) ? =>
    client.dispose()
    match \exhaustive\ source
    | let driver: _Driver => driver.close()
    | let c: _PairConnector => h.assert_true(c.dispose() is None)
    end
    if held then h.assert_true(disk.open() is _StoreLocked) end
    h.assert_true(worker.dispose() is None)
    h.assert_true(worker.dispose() is None)
    _TestEpoch.disk(h, disk, epoch, 0, false)?

  fun ref input(text: String) ? =>
    let driver = source as _Driver
    var action = driver.start(text.array())
    var steps: USize = 0
    while steps < 64 do
      steps = steps + 1
      match action
      | let chunks: Array[ByteSeq] val =>
        transfer(_CutExample.unpack(chunks)?)?
        h.assert_true(driver.written())
      | let err: String => h.fail(err); error
      end
      if driver.idle() then return end
      action = driver.resume()
    end
    error

  fun ref transfer(body: _Bytes): _CoordCredit ? =>
    sequence = sequence + 1
    var action: (_ListenerAdvance | _ListenerReply) = worker.transfer(body)
    var steps: USize = 0
    while steps < 64 do
      steps = steps + 1
      match action
      | let record: _WorkerRecord =>
        h.assert_is[_OutputTurn](turn, record.turn)
        records.push((record.frame, String.from_array(_Join(record.chunks))))
        let outgoing = client.peer.worker.record(record.frame, record.chunks)
        turn = _OutputTurn(client.answer(outgoing)? as _OutputCredited)
        action = worker.output(turn)
      | _WorkerPending => action = worker.resume()
      | let credit: _CoordCredit =>
        h.assert_eq[U64](epoch, credit.epoch)
        h.assert_eq[U64](sequence, credit.sequence)
        return credit
      | let err: String => h.fail(err); error
      else error
      end
    end
    error

  fun ref vote(cp: U64, position: U64): _OutputPrepared ? =>
    request_vote(_CoordPrepare(epoch, cp, position))?

  fun ref request_vote(request: _CoordPrepare): _OutputPrepared ? =>
    let cp = request.cp_id
    let position = request.position
    let cmd = worker.prepare(request) as _WorkerPrepare
    h.assert_is[_OutputTurn](turn, cmd.turn)
    h.assert_eq[U64](cp, cmd.cp)
    h.assert_eq[U64](position, cmd.position)
    let action = client.peer.worker.prepare(cmd.cp, cmd.position)
    let yes = client.answer(action)? as _OutputPrepared
    turn = _OutputTurn(yes)
    yes

  fun ref write(cp: U64 = 1, position: U64 = 5): _OutputPrepared ? =>
    let yes = vote(cp, position)?
    worker.output(turn, 1, 1) as _StepProgress
    yes

  fun ref prepared(cp: U64 = 1): _Bytes ? =>
    complete(cp)?._2

  fun ref complete(cp: U64): (_CoordPrepared, _Bytes) ? =>
    var steps: USize = 0
    while steps < 64 do
      steps = steps + 1
      match worker.step()
      | let p: _CoordPrepared =>
        let file = _TestWorkerFixture.file(disk.dir, "pair.prepared")?
        let bytes = _ReadAllBytes(file)?
        h.assert_eq[U64](epoch, p.epoch)
        h.assert_eq[U64](cp, p.cp_id)
        h.assert_array_eq[U8](_PairBytes.digest(bytes), p.digest)
        return (p, bytes)
      | let err: String => h.fail(err); error
      end
    end
    error

  fun ref publish(cp: U64 = 1, position: U64 = 5): _OutputCommitted ? =>
    let yes = write(cp, position)?
    let bytes = prepared(cp)?
    promote(_CoordCommit(epoch, cp), bytes, yes)?

  fun ref promote(msg: _CoordCommit, bytes: _Bytes, yes: _OutputPrepared)
    : _OutputCommitted ?
  =>
    let cmd = worker.commit(msg) as _WorkerCommit
    h.assert_is[_OutputTurn](turn, cmd.turn)
    _TestEpoch.file(h, disk, "pair.prepared", None)?
    _TestEpoch.file(h, disk, "pair.current", bytes)?
    let action = client.peer.worker.commit(cmd.decision)
    let ack = client.answer(action)? as _OutputCommitted
    _LedgerFixture.check(h, yes.receipt, ack.receipt)
    turn = _OutputTurn(ack)
    ack

  fun ref barrier(cp: U64, position: U64): _LedgerReceipt ? =>
    let ack = publish(cp, position)?
    let done = worker.output(turn) as _CoordCommitted
    h.assert_eq[U64](epoch, done.epoch)
    h.assert_eq[U64](cp, done.cp_id)
    ack.receipt

  fun ref drain(position: U64) ? =>
    finish(_CoordEnd(epoch, sequence, position))?

  fun ref finish(msg: _CoordEnd): _CoordDrained ? =>
    let position = msg.count
    let cmd = worker.finish(msg) as _WorkerFinish
    h.assert_is[_OutputTurn](turn, cmd.turn)
    h.assert_eq[U64](position, cmd.position)
    let confirm = client.answer(client.peer.worker.finish(cmd.position))?
    client.send(confirm)? as _ReceiverConfirmed
    client.peer.worker.sent() as _OutputClose
    let done = worker.settled(_OutputFinished) as _CoordDrained
    h.assert_eq[U64](epoch, done.epoch)
    h.assert_eq[U64](sequence, done.sequence)
    h.assert_eq[U64](position, done.count)
    done

  fun ref first() ? =>
    for text in _CutExample.inputs().values() do input(text)? end
