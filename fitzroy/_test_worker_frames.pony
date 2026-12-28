use buffered = "buffered"
use files = "files"
use pt = "pony_test"

primitive \nodoc\ _WorkerEncoder
  fun apply(text: String, writer: buffered.Writer): Array[ByteSeq] val =>
    match text
    | "0" => []
    | "1" => [""; ""]
    else [""; text; ""]
    end

primitive \nodoc\ _WorkerFrames
  fun job(): _CommittedSpec ? =>
    let src = ReplaySourceConfig[String](_Word, "127.0.0.1", 0, "s1")
    let sink = TCPSinkConfig[String](_WorkerEncoder, "127.0.0.1", 1)
    let app = Fitzroy.replay_source[String]("Input", src)
      .to(_FailSplit where max_outputs = 8)
      .to_sink(sink)
    _TestCommittedFixture.job(app)?

  fun open(dir: files.FilePath, job': _CommittedSpec): _ReservedWorker ? =>
    let f = _TestWorkerFixture
    _TestReserve(dir, job', f.id())? as _ReservedWorker

  fun fresh(dir: files.FilePath, job': _CommittedSpec): _ReservedWorker ? =>
    _CommittedStorage.init(dir, job', _TestWorkerFixture.gen()) as _Bytes
    open(dir, job')?

class \nodoc\ iso _TestWorkerFrames is pt.UnitTest
  fun name(): String => "ledger/worker/frames"

  fun apply(h: pt.TestHelper) ? =>
    let root = _ReceiverFixture.root(h)?
    let job = _WorkerFrames.job()?
    let raw: _Driver = job.replay.bind()
    h.assert_eq[USize](0, _CollectOutputs(h, raw, "01")?.size())
    h.assert_array_eq[String](["a"], _CollectOutputs(h, raw, "a")?)
    let inputs = [""; "0"; "1"; "a"; "a01b"]
    let cases: Array[Array[String] val] =
      [ []; [""]; [""]; ["a"]; ["a"; ""; ""; "b"] ]
    for (i, first) in inputs.pairs() do
      for (j, second) in inputs.pairs() do
        let key = i.string() + "-" + j.string()
        let dir = _SubDir(h, root, consume key)?
        let x = _TestWorkerDrive(_WorkerFrames.fresh(dir, job)?)?
        h.assert_array_eq[String](cases(i)?, x.frame(first)?)
        h.assert_array_eq[String](cases(j)?, x.frame(second)?)
        let count = (cases(i)?.size() + cases(j)?.size()).u64()
        let b = x.worker.decision().binding
        let vote =
          _LedgerReceipt(
            b,
            1,
            1,
            0,
            _LedgerFixture.bytes(0),
            2,
            count,
            _LedgerFixture.bytes(4))
        x.begin(vote)?
        let commit = x.publish()?
        h.assert_true(commit.decision.receipt.matches(vote))
        h.assert_true(commit.decision.check(x.ready.state, vote) is None)
        x.confirm(vote)?
        x.worker.dispose()
        let y = _TestWorkerDrive(_WorkerFrames.open(dir, job)?)?
        h.assert_eq[U64](2, y.worker.completed())
        h.assert_array_eq[String](cases(j)?, y.frame(second)?)
        h.assert_array_eq[String](cases(i)?, y.frame(first)?)
        y.worker.dispose()
      end
    end
    for input in ["bad"; "a!"].values() do
      let dir = _SubDir(h, root, input)?
      let w = _WorkerFrames.fresh(dir, job)?
      _TestWorkerDrive(w)?
      if input == "bad" then
        let msg = w.start(input.array()) as String
        h.assert_true(msg.contains("computation failed"))
      else
        w.start(input.array()) as _WorkerPending
        w.resume() as _WorkerRecord
        w.output(_OutputTurn(_OutputCredited)) as _WorkerPending
        h.assert_true((w.resume() as String).contains("iterator failed"))
      end
      h.assert_true(w.stopped())
      h.assert_true(w.decision().receipt is None)
      h.assert_eq[U64](0, w.completed())
      w.prepare() as String
      _WorkerLocks(h, dir, false, true)?
      w.dispose()
      _WorkerLocks(h, dir, false, false)?
    end
