use files = "files"
use pt = "pony_test"

class \nodoc\ iso _TestWorkerAdmission is pt.UnitTest
  fun name(): String => "ledger/worker/admission"

  fun apply(h: pt.TestHelper) ? =>
    let root = _ReceiverFixture.root(h)?
    let job = _WorkerFrames.job()?
    let prefixes =
      [ "opening"; "idle"; "pending"; "credit"; "advanced"; "preparing"
        "writing"; "committing"; "finishing"; "disposed" ]
    for phase in prefixes.values() do
      for cmd in ["start"; "resume"; "prepare"; "step"; "finish"; "reply"]
        .values()
      do
        match (phase, cmd)
        | ("idle", "start") | ("idle", "finish") | ("pending", "resume")
        | ("credit", "reply") | ("advanced", "start")
        | ("advanced", "prepare") | ("writing", "step") => continue
        end
        let key: String = phase + "-" + cmd
        let dir = _SubDir(h, root, key)?
        let w = _prefix(h, job, dir, phase)?
        let prior = w.decision()
        let result: _WorkerAction =
          match cmd
          | "start" => w.start("a".array())
          | "resume" => w.resume()
          | "prepare" => w.prepare()
          | "step" => w.step()
          | "finish" => w.finish()
          | "reply" => w.output(_OutputTurn(_OutputCredited))
          else error
          end
        match result
        | let _: String => None
        else h.fail("accepted " + key)
        end
        h.assert_true(w.stopped(), key)
        h.assert_true(w.decision() is prior, key)
        w.start("a".array()) as String
        w.step() as String
        _WorkerLocks(h, dir, false, phase != "disposed")?
        w.dispose()
        _WorkerLocks(h, dir, false, false)?
      end
    end
    let path = _SubDir(h, root, "spent")?
    let worker = _prefix(h, job, path, "credit")?
    let credit = _OutputTurn(_OutputCredited)
    worker.output(credit) as _WorkerPending
    let next = worker.resume() as _WorkerRecord
    h.assert_true(next.turn is credit)
    worker.output(credit) as String
    h.assert_true(worker.stopped())
    worker.dispose()

  fun _prefix(
    h: pt.TestHelper,
    job: _CommittedSpec,
    dir: files.FilePath,
    phase: String)
    : _ReservedWorker ?
  =>
    let w = _WorkerFrames.fresh(dir, job)?
    if phase == "opening" then return w end
    let x = _TestWorkerDrive(w)?
    match phase
    | "idle" => None
    | "disposed" => w.dispose()
    | "finishing" =>
      let f = w.finish() as _WorkerFinish
      h.assert_true(f.turn is x.turn)
      h.assert_eq[U64](0, f.position)
    | "pending" | "credit" =>
      w.start("ab".array()) as _WorkerPending
      if phase == "credit" then w.resume() as _WorkerRecord end
    else
      h.assert_eq[USize](0, x.frame("")?.size())
      if phase == "advanced" then return w end
      if phase == "preparing" then
        x.prepare()?
      else
        let b = w.decision().binding
        let g = _LedgerFixture
        let vote = _LedgerReceipt(b, 1, 1, 0, g.bytes(0), 1, 0, g.bytes(1))
        x.begin(vote)?
        if phase == "committing" then x.publish()? end
      end
    end
    w
