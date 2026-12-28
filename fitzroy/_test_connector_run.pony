use pt = "pony_test"

class \nodoc\ _TestConnectorRun
  let h: pt.TestHelper
  let roots: _TestPairRoots
  let c: _PairConnector
  let l: _TestListenerRun
  var position: U64

  new create(
    h': pt.TestHelper,
    index: USize = 6,
    epoch: U64 = 8,
    fault: String = "",
    old: (_TestPairRoots | None) = None)
    ?
  =>
    h = h'
    roots =
      match old
      | let previous: _TestPairRoots => previous
      else _TestPairRoots(h, index, epoch, fault)?
      end
    l = _TestListenerRun(h where epoch' = epoch, saved = roots)?
    c = l.source as _PairConnector
    position =
      match roots.head
      | let head: _LedgerReceipt => head.position
      else 0
      end
    h.assert_eq[U64](position, c.saved())
    h.assert_true(roots.c.open() is _StoreLocked)

  fun ref dispose(held: Bool = true) ? =>
    if held then h.assert_true(roots.c.open() is _StoreLocked) end
    l.dispose()?
    _TestEpoch.disk(h, roots.c, l.epoch, l.epoch, false)?

  fun ref input(text: String) ? =>
    var action = c.start(text.array())
    var steps: USize = 0
    while steps < 64 do
      steps = steps + 1
      match \exhaustive\ action
      | let chunks: Array[ByteSeq] val =>
        let credit = l.transfer(_CutExample.unpack(chunks)?)?
        action = c.credit(credit)
      | _WorkerPending => action = c.resume()
      | let idle: _WorkerIdle =>
        position = position + 1
        h.assert_eq[U64](position, idle.position)
        return
      | let err: String => h.fail(err); error
      end
    end
    error

  fun ref first() ? =>
    for text in _CutExample.inputs().values() do input(text)? end

  fun ref prepare(cp: U64 = 1): (_OutputPrepared, _CoordPrepared, _Bytes) ? =>
    let msg = c.prepare() as _CoordPrepare
    h.assert_eq[U64](l.epoch, msg.epoch)
    h.assert_eq[U64](cp, msg.cp_id)
    h.assert_eq[U64](position, msg.position)
    let yes = l.request_vote(msg)?
    l.worker.output(l.turn, 1, 1) as _StepProgress
    (let p, let bytes) = l.complete(cp)?
    (yes, p, bytes)

  fun ref decide(msg: _CoordPrepared): (_CoordCommit | String) ? =>
    let before = c.saved()
    let io = roots.io
    io.done.clear()
    match c.prepared(msg, 1, 1)
    | let err: String => return err
    end
    h.assert_eq[U64](before, c.saved())
    var steps: USize = 0
    while steps < 64 do
      steps = steps + 1
      let offset = io.done.size()
      let result = c.step()
      h.assert_eq[U64](before, c.saved())
      match \exhaustive\ result
      | _StepProgress =>
        h.assert_eq[USize](offset + 1, io.done.size())
        h.assert_eq[String]("step", io.done(offset)?)
      | let commit: _CoordCommit =>
        h.assert_eq[String]("flush", io.done(offset)?)
        h.assert_eq[String]("confirm", io.done(io.done.size() - 1)?)
        h.assert_eq[U64](l.epoch, commit.epoch)
        h.assert_eq[U64](msg.cp_id, commit.cp_id)
        return commit
      | let err: String => return err
      end
    end
    error

  fun ref publish(cp: U64 = 1): (_CoordCommitted, _LedgerReceipt) ? =>
    let before = c.saved()
    (let yes, let p, let image) = prepare(cp)?
    let commit = decide(p)? as _CoordCommit
    let ack = l.promote(commit, image, yes)?
    let done = l.worker.output(l.turn) as _CoordCommitted
    h.assert_eq[U64](before, c.saved())
    (done, ack.receipt)

  fun ref barrier(cp: U64): _LedgerReceipt ? =>
    (let done, let receipt) = publish(cp)?
    h.assert_eq[U64](position, c.committed(done) as U64)
    h.assert_eq[U64](position, c.saved())
    receipt

  fun ref drain() ? =>
    let msg = c.finish() as _CoordEnd
    h.assert_eq[U64](l.epoch, msg.epoch)
    h.assert_eq[U64](l.sequence, msg.sequence)
    h.assert_eq[U64](position, msg.count)
    let done = l.finish(msg)?
    let reply = c.drained(done) as _CoordConfirm
    l.worker.confirm(reply) as _StepDone
    c.drained(done) as String
