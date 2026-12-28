use files = "files"
use pt = "pony_test"

class \nodoc\ iso _TestWorkerAgreement is pt.UnitTest
  fun name(): String => "ledger/worker/agreement"

  fun apply(h: pt.TestHelper) ? =>
    let root = _ReceiverFixture.root(h)?
    let x = _TestPublication()?
    let v = x.vote
    let b = v.binding
    let other = x.job.binding(_TestWorkerFixture.other())?
    let p = x.prior as _LedgerReceipt
    let bad = _LedgerFixture.second(b, 8, 2, 1, p.digest, 2, 2)
    for stage in ["ready"; "ack"].values() do
      let r = if stage == "ready" then p else v end
      let wrong =
        _LedgerReceipt(
          b,
          r.epoch,
          r.cp_id,
          r.base,
          r.previous,
          r.position,
          r.count + 1,
          r.digest)
      let states =
        [ _LedgerState._create(other, 8, r, None)
          _LedgerState._create(b, 7, r, None)
          _LedgerState._create(b, 8, wrong, None)
          _LedgerState._create(b, 8, r, _LedgerPrepared(v)) ]
      for (i, state) in states.pairs() do
        let dir = _SubDir(h, root, stage + i.string())?
        let ready = _OutputReady(state, 4096)
        if stage == "ready" then
          x.seed(dir)?
          let w = x.open(dir)?
          w.output(_OutputTurn(ready)) as String
          _failed(h, dir, x, w, false)?
        else
          _ack(h, dir, x, _OutputCommitted(ready, v))?
        end
      end
    end
    let good = _LedgerState._create(b, 8, v, None)
    let quota = _OutputCommitted(_OutputReady(good, 4095), v)
    _ack(h, _SubDir(h, root, "quota")?, x, quota)?
    let mismatch = _OutputCommitted(_OutputReady(good, 4096), bad)
    _ack(h, _SubDir(h, root, "receipt")?, x, mismatch)?

    let g = _LedgerFixture
    let votes =
      [ g.second(other, 8, 2, 1, p.digest, 2, 1)
        g.second(b, 7, 2, 1, p.digest, 2, 1)
        g.second(b, 8, 1, 0, g.bytes(0), 2, 1)
        g.second(b, 8, 2, 0, p.digest, 2, 1)
        g.second(b, 8, 2, 1, g.bytes(9), 2, 1)
        g.second(b, 8, 2, 1, p.digest, 3, 1) ]
    for (i, vote) in votes.pairs() do
      let dir = _SubDir(h, root, "vote" + i.string())?
      let run = x.start(dir)?
      run.prepare()?
      run.worker.output(_OutputTurn(_OutputPrepared(run.ready, vote))) as String
      _failed(h, dir, x, run.worker, false)?
    end
    for point in ["identity"; "bytes"; "entries"].values() do
      let dir = _SubDir(h, root, point)?
      let run = x.start(dir)?
      run.prepare()?
      let prior =
        if point == "identity" then _OutputReady(run.ready.state, 4096)
        else run.ready
        end
      let turn = _OutputTurn(_OutputPrepared(prior, v))
      let entries: USize = if point == "entries" then 0 else 1 end
      let bytes: USize = if point == "bytes" then 0 else 1 end
      run.worker.output(turn, entries, bytes) as String
      _failed(h, dir, x, run.worker, false)?
    end

  fun _ack(
    h: pt.TestHelper,
    dir: files.FilePath,
    x: _TestPublication,
    ack: _OutputCommitted)
    ?
  =>
    let run = x.start(dir)?
    run.begin(x.vote)?
    run.publish()?
    let w = run.worker
    h.assert_true(_SameHead(w.decision().receipt, x.prior))
    h.assert_true(w.paused())
    w.output(_OutputTurn(ack)) as String
    _failed(h, dir, x, w, true)?

  fun _failed(
    h: pt.TestHelper,
    dir: files.FilePath,
    x: _TestPublication,
    w: _ReservedWorker,
    published: Bool)
    ?
  =>
    h.assert_true(w.stopped())
    h.assert_true(_SameHead(w.decision().receipt, x.prior))
    w.step() as String
    w.start("a".array()) as String
    w.prepare() as String
    x.check(dir, published)?
    _WorkerLocks(h, dir, false, true)?
    w.dispose()
    _WorkerLocks(h, dir, false, false)?
    x.reopen(dir, published)?
