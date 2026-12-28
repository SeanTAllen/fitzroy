use files = "files"
use pt = "pony_test"

class \nodoc\ iso _TestWorkerExhaustion is pt.UnitTest
  fun name(): String => "ledger/worker/limits"

  fun apply(h: pt.TestHelper) ? =>
    let root = _ReceiverFixture.root(h)?
    let f = _TestWorkerFixture
    let job = _TestCommittedFixture.plain()?
    let b = job.binding(f.id())?
    let max = U64.max_value()
    let g = _LedgerFixture
    let full = g.second(b, 5, max, max - 1 where pos = max)
    let end_pos = g.second(b, 5, 2, 1 where pos = max)
    for (i, r) in [full; end_pos; g.first(b)].pairs() do
      for cmd in ["finish"; "start"].values() do
        let dir = _SubDir(h, root, cmd + i.string())?
        let saved: U64 = if i == 2 then max - 1 else 7 end
        let w = _open(dir, job, r, saved)?
        let x = _TestWorkerDrive(w)?
        if cmd == "finish" then
          let finish = w.finish() as _WorkerFinish
          h.assert_true(finish.turn is x.turn)
          h.assert_eq[U64](r.position, finish.position)
        else
          h.assert_eq[String](
            "output / worker exhausted", w.start("a".array()) as String)
          h.assert_true(w.stopped())
        end
        w.dispose()
      end
    end
    let last = g.second(b, 5, max - 1, max - 2 where pos = max - 1)
    for cmd in ["overflow"; "last"].values() do
      let dir = _SubDir(h, root, cmd)?
      let w = _open(dir, job, last, 7)?
      let x = _TestWorkerDrive(w)?
      h.assert_array_eq[String](["a"], x.frame("a")?)
      h.assert_eq[U64](max, w.completed())
      if cmd == "overflow" then
        h.assert_eq[String](
          "output / worker exhausted", w.start("b".array()) as String)
      else
        let next = g.second(b, 8, max, max - 1, last.digest, max, 1)
        x.begin(next)?
        let commit = x.publish()?
        h.assert_eq[U64](max, commit.decision.request.cp_id)
        x.confirm(next)?
        h.assert_eq[U64](max, (w.finish() as _WorkerFinish).position)
      end
      w.dispose()
    end

  fun _open(
    dir: files.FilePath,
    job: _CommittedSpec,
    r: _LedgerReceipt,
    saved: U64)
    : _ReservedWorker ?
  =>
    let f = _TestWorkerFixture
    let image = _TestCommittedFixture.image(job, r)?
    f.seed(dir, f.bytes(job, f.id(), saved)?, 26 where current = image)?
    _WorkerFrames.open(dir, job)?
