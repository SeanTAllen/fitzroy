use buffered = "buffered"
use pt = "pony_test"

primitive \nodoc\ _TestChunks is Codec[Array[ByteSeq] val]
  fun schema(): String => "chunks/1"

  fun encode(input: Array[ByteSeq] val, writer: buffered.Writer)
    : Array[ByteSeq] val ?
  =>
    if writer.size() > 0 then error end
    writer.u8(42)
    input

  fun decode(data: Array[U8] val): Array[ByteSeq] val ? => error

class \nodoc\ iso _TestCommittedEncoding is pt.UnitTest
  fun name(): String => "committed/encoding"

  fun apply(h: pt.TestHelper) ? =>
    let step = _CommittedWrite[Array[ByteSeq] val](_TestChunks)
    let full = _LedgerFixture.bytes(17, 1_048_576)
    let exact = step([full], 1) as Array[ByteSeq] val
    h.assert_true(exact(0)? is full)
    h.assert_eq[String](
      "output / record too large", step([full; "x"], 1) as String)
    let over = recover val Array[ByteSeq].init("", 65) end
    h.assert_eq[String]("output / too many buffers", step(over, 1) as String)
    let empty = step([], 1) as Array[ByteSeq] val
    h.assert_eq[USize](0, empty.size())
    h.for_all[U64](recover val pt.Generators.u64() end)(
      {(bits, check) ? =>
        let raw = recover trn Array[ByteSeq](64) end
        let expected = Array[ByteSeq]
        var i: U64 = 0
        while i < 64 do
          if ((bits >> i) and 1) == 0 then
            raw.push("")
          else
            let text: String = i.string()
            let part: ByteSeq =
              if (i and 1) == 0 then text else text.array() end
            raw.push(part)
            expected.push(part)
          end
          i = i + 1
        end
        let writer = _CommittedWrite[Array[ByteSeq] val](_TestChunks)
        let actual = writer(consume raw, 1) as Array[ByteSeq] val
        check.assert_eq[USize](expected.size(), actual.size())
        for (index, part) in expected.pairs() do
          check.assert_true(actual(index)? is part)
        end
      })?

primitive \nodoc\ _TestOutputSplit
  fun name(): String => "Split"

  fun apply(input: String): Iterator[String] =>
    match input
    | "skip" => Array[String].values()
    else ["first"; input].values()
    end

primitive \nodoc\ _TestOutputText is Codec[String]
  fun schema(): String => "text"

  fun encode(input: String, writer: buffered.Writer): Array[ByteSeq] val ? =>
    if input == "fail" then error end
    [input]

  fun decode(data: Array[U8] val): String ? => error

class \nodoc\ iso _TestCommittedFanout is pt.UnitTest
  fun name(): String => "committed/fanout"

  fun apply(h: pt.TestHelper) ? =>
    let input = ReplaySourceConfig[String](_Word, "127.0.0.1", 0, "stream")
    let pipe = Fitzroy.replay_source[String]("Input", input)
    let id = _TestDeclaration.id()
    let app =
      Fitzroy.to_committed_sink[String](
        pipe.to[String](_TestOutputSplit, 2), _TestOutputText, id)
    let job = app._spec("Job", "1") as _CommittedSpec
    let driver: _Driver = job.bind()
    h.assert_true(driver.start("skip".array()) is None)
    h.assert_true(driver.resume() is None)
    h.assert_eq[U64](1, driver.completed())
    for frame in [""; "fail"].values() do
      h.assert_true(driver.start(frame.array()) is None)
      let first = driver.resume() as Array[ByteSeq] val
      h.assert_eq[String]("first", first(0)? as String)
      h.assert_true(driver.written())
      if frame == "" then
        let second = driver.resume() as Array[ByteSeq] val
        h.assert_eq[USize](0, second.size())
        h.assert_true(driver.written())
        h.assert_true(driver.resume() is None)
      else
        h.assert_eq[String]("output / encode failed", driver.resume() as String)
        h.assert_true(driver.stopped())
      end
      h.assert_eq[U64](2, driver.completed())
    end
    _failed_interval(h, job)?

  fun _failed_interval(h: pt.TestHelper, job: _CommittedSpec) ? =>
    let dir = _ReceiverFixture.root(h)?
    let w = _WorkerFrames.fresh(dir, job)?
    let x = _TestWorkerDrive(w)?
    h.assert_array_eq[String](["first"; "ok"], x.frame("ok")?)
    let vote =
      _LedgerReceipt(
        w.decision().binding,
        1,
        1,
        0,
        _LedgerFixture.bytes(0),
        1,
        2,
        _LedgerFixture.bytes(4))
    x.begin(vote)?
    x.publish()?
    x.confirm(vote)?
    w.start("fail".array()) as _WorkerPending
    let record = w.resume() as _WorkerRecord
    h.assert_eq[String]("first", String.from_array(_Join(record.chunks)))
    w.output(_OutputTurn(_OutputCredited)) as _WorkerPending
    h.assert_eq[String]("output / encode failed", w.resume() as String)
    h.assert_true(w.stopped())
    h.assert_eq[U64](1, w.completed())
    h.assert_true(_SameHead(vote, w.decision().receipt))
    w.dispose()
    let next = _WorkerFrames.open(dir, job)?
    h.assert_eq[U64](1, next.completed())
    h.assert_true(_SameHead(vote, next.decision().receipt))
    next.dispose()
