use files = "files"
use pt = "pony_test"

class \nodoc\ iso _TestWorkerRoundtrip is pt.UnitTest
  fun name(): String => "ledger/worker/roundtrip"

  fun apply(h: pt.TestHelper) ? =>
    let custom = _WorkerFrames.job()?.binding(_TestWorkerFixture.id())?
    let probe = _TestOutputFixture(h, 5 where binding = custom)?
    probe.start()?
    probe.worker.dispose()
    for cut in ["prepared"; "published"; "lost"].values() do
      let root = _ReceiverFixture.root(h)?
      let dir = _SubDir(h, root, "worker")?
      let data = _SubDir(h, root, "receiver")?
      let job = _WorkerFrames.job()?
      let w = _WorkerFrames.fresh(dir, job)?
      let store = _History(data, w.decision().binding)?
      let first = _WorkerPair(h, dir, job, store, w)?
      try
        first.save("0a", 1)?
        first.save("", 2)?
        first.save("b", 3, cut)?
        _visible(h, data, if cut == "lost" then 3 else 2 end, 1)?
      else error
      then first.dispose()
      end

      let next = _WorkerFrames.open(dir, job)?
      let again = _WorkerPair(h, dir, job, store, next)?
      try
        let replay = cut == "prepared"
        let pos: U64 = if replay then 2 else 3 end
        h.assert_eq[U64](pos, next.completed(), cut)
        h.assert_eq[U64](2, next.decision().session, cut)
        let prior = next.decision().receipt as _LedgerReceipt
        h.assert_eq[U64](1, prior.epoch, cut)
        h.assert_eq[U64](pos, prior.cp_id, cut)
        _visible(h, data, pos, 1)?
        if replay then again.save("b", 3)? end
        again.save("1", 4)?
        again.drain()?
        _visible(h, data, 4, if replay then 2 else 1 end)?
      else error
      then again.dispose()
      end
    end

  fun _visible(
    h: pt.TestHelper,
    dir: files.FilePath,
    count: U64,
    third: U64)
    ?
  =>
    let probe = _SnapshotProbe
    let snapshot = _LedgerSnapshot(dir, probe)
    try
      let pull = _PullSnapshot(h, snapshot, probe)
      let header = pull() as _SnapshotHeader
      h.assert_eq[U64](count, header.position)
      let expected: Array[Array[String] val] = [[""; "a"]; []; ["b"]; [""]]
      let epochs = [as U64: 1; 1; third; 2]
      for (i, outputs) in expected.pairs() do
        if i.u64() == count then break end
        let n = i.u64() + 1
        let interval = pull() as _SnapshotInterval
        h.assert_eq[U64](epochs(i)?, interval.epoch)
        h.assert_eq[U64](n, interval.cp_id)
        h.assert_eq[U64](n, interval.position)
        h.assert_eq[U64](outputs.size().u64(), interval.count)
        for (j, text) in outputs.pairs() do
          let record = pull() as _ProvisionalRecord
          h.assert_eq[U64](j.u64() + 1, record.sequence)
          h.assert_eq[U64](n, record.frame)
          h.assert_eq[U64](j.u64() + 1, record.ordinal)
          h.assert_array_eq[U8](text.array(), record.payload)
        end
      end
      h.assert_true(pull() is _SnapshotEnd)
      pull.retired()
    else error
    then snapshot.dispose()
    end

class \nodoc\ _WorkerPair
  let _h: pt.TestHelper
  let _dir: files.FilePath
  let _job: _CommittedSpec
  let _worker: _ReservedWorker
  embed _pair: _TestOutputPair
  var _turn: _OutputTurn

  new create(
    h: pt.TestHelper,
    dir: files.FilePath,
    job: _CommittedSpec,
    store: _History,
    w: _ReservedWorker)
    ?
  =>
    _h = h
    _dir = dir
    _job = job
    _worker = w
    let d = w.decision()
    _pair = _TestOutputPair(h, store, d.session, 4096)?
    let offer = _pair.send(_pair.peer.worker.start(d))? as _ReceiverOffer
    let resolve = _pair.peer.respond(offer.chunks, true)?
    _turn = _OutputTurn(_pair.answer(resolve)? as _OutputReady)
    let idle = w.output(_turn) as _WorkerIdle
    h.assert_eq[U64](w.completed(), idle.position)

  fun ref dispose() =>
    _pair.dispose()
    _worker.dispose()

  fun ref _input(input: String, frame: U64) ? =>
    var a: _WorkerAction = _worker.start(input.array())
    var steps: USize = 0
    while steps < 16 do
      steps = steps + 1
      match a
      | _WorkerPending => a = _worker.resume()
      | let r: _WorkerRecord =>
        _h.assert_true(_turn is r.turn)
        _h.assert_eq[U64](frame, r.frame)
        let data = _pair.peer.worker.record(r.frame, r.chunks)
        _turn = _OutputTurn(_pair.answer(data)? as _OutputCredited)
        a = _worker.output(_turn)
      | let idle: _WorkerIdle =>
        _h.assert_eq[U64](frame, idle.position)
        return
      else error
      end
    end
    error

  fun ref save(input: String, cp: U64, cut: String = "") ? =>
    let prior = _worker.decision()
    _input(input, cp)?
    let p = _worker.prepare() as _WorkerPrepare
    _h.assert_true(p.turn is _turn)
    _h.assert_eq[U64](cp, p.cp)
    _h.assert_eq[U64](cp, p.position)
    let client = _pair.peer.worker
    let v = _pair.answer(client.prepare(p.cp, p.position))? as _OutputPrepared
    _h.assert_eq[U64](prior.session, v.receipt.epoch)
    _turn = _OutputTurn(v)
    _worker.output(_turn) as _StepProgress
    if cut == "prepared" then return end
    let c = _worker.step() as _WorkerCommit
    _h.assert_true(c.turn is _turn)
    _h.assert_true(_worker.paused())
    _h.assert_true(_worker.decision() is prior)
    let f = _TestWorkerFixture
    let epoch = f.bytes(_job, f.id(), prior.session)?
    let image = _TestCommittedFixture.image(_job, v.receipt)?
    f.check(_h, _dir, epoch, 26 where current = image)?
    if cut == "published" then return end
    let offer = _pair.send(client.commit(c.decision))? as _ReceiverOffer
    if cut == "lost" then return end
    _turn = _OutputTurn(_pair.peer.respond(offer.chunks)? as _OutputCommitted)
    let ack = _worker.output(_turn) as _WorkerConfirmed
    _h.assert_eq[U64](cp, ack.cp)
    _h.assert_eq[U64](cp, ack.position)
    _h.assert_true(_worker.idle())
    _pair.peer.same(v.receipt, _worker.decision().receipt)

  fun ref drain() ? =>
    let f = _worker.finish() as _WorkerFinish
    _h.assert_true(f.turn is _turn)
    _h.assert_eq[U64](4, f.position)
    let client = _pair.peer.worker
    let confirm = _pair.answer(client.finish(f.position))?
    _pair.send(confirm)? as _ReceiverConfirmed
    client.sent() as _OutputClose
    _pair.peer.retired()?
