use buffered = "buffered"
use pt = "pony_test"
use time = "time"

class \nodoc\ iso _TestCommittedCallbacks is pt.UnitTest
  fun name(): String => "committed/callbacks"

  fun apply(h: pt.TestHelper) ? =>
    let root = _ReceiverFixture.root(h)?
    let d = _SubDir(h, root, "worker")?
    let cap = _CommandCapture(root, [], false, "worker")?
    h.long_test(time.Nanos.from_seconds(5))
    let calls = _CommittedCalls(h)
    let probe = _CountOutput(calls)
    let input = Pipeline[String, Replayable]._from("Input", _CountBinds(calls))
    let counts =
      input.key_by(_Word).to[String, _Counter](probe, 1, _CountStorage(calls))
    let app =
      Fitzroy.to_committed_sink[String](counts, probe, _TestDeclaration.id())
    // Track state and output schemas (s, o), bind (b), initial state (i),
    // encode (e) and decode (d) in order.
    calls.check("")
    try
      h.assert_true(app._provision("Job", d, "1", cap.out) is None)
      calls.check("so")
      let lineage = cap.text()?.trim(0, 32)
      match app._prepare("Job", "1", lineage, 1)
      | (let spec: _CommittedSpec, let _: _Endpoints, let _: _Bytes) =>
        calls.check("soso")
        let driver: _Driver = spec.bind()
        calls.check("sosob")
        let chunks = driver.start("key".array()) as Array[ByteSeq] val
        h.assert_eq[String]("1", chunks(0)? as String)
        calls.check("sosobie", true)
      else error
      end
    else error
    then cap.dispose()
    end

actor \nodoc\ _CommittedCalls
  let _h: pt.TestHelper
  let _calls: String ref = String

  new create(h: pt.TestHelper) => _h = h

  be record(event: U8) => _calls.push(event)

  be check(expected: String, finish: Bool = false) =>
    _h.assert_eq[String](expected, _calls.clone())
    if finish then _h.complete(true) end

class \nodoc\ val _CountBinds is _Path[String]
  let _calls: _CommittedCalls

  new val create(calls: _CommittedCalls) => _calls = calls

  fun address(): String => "127.0.0.1"
  fun service(): U16 => 0
  fun framing(): _Framing => None
  fun source_desc(): _SourceDesc => _ReplaySourceDesc("stream")
  fun issue(): None => None
  fun windowed(): Bool => false
  fun position(): USize => 0
  fun partitions(state: Array[USize], stateless: Array[USize]) => None
  fun describe(coverage: _Coverage): None => None
  fun checkpoint(stages: Array[_CheckpointStage]): None => None

  fun val bind(
    dest: _Step[String],
    cut: (_Cut | None) = None,
    slots: _SlotBinding = None,
    clock: (_FrameTime | None) = None)
    : _Head
  =>
    _calls.record('b')
    _Read[String](_Word, dest)

  fun val before(
    cut: _Cut,
    slots: (Array[_StateSlot] | None) = None,
    epoch: (U64 | None) = None)
    : _Head ?
  =>
    error

  fun val after(
    cut: _Cut,
    dest: _Step[String],
    slots: (Array[_StateSlot] | None) = None,
    base_frame: U64 = 0,
    expected_epoch: (U64 | None) = None)
    : _Inbound ?
  =>
    error

class \nodoc\ val _CountOutput
  let calls: _CommittedCalls

  new val create(calls': _CommittedCalls) => calls = calls'

  fun name(): String => "Count"

  fun initial_state(): _Counter =>
    calls.record('i')
    _Counter

  fun apply(word: String, state: _Counter): String => _Count(word, state)

  fun schema(): String =>
    calls.record('o')
    "text"

  fun encode(input: String, writer: buffered.Writer): Array[ByteSeq] val =>
    calls.record('e')
    [input]

  fun decode(data: Array[U8] val): String =>
    calls.record('d')
    ""

class \nodoc\ val _CountStorage is StateCodec[_Counter]
  let _calls: _CommittedCalls

  new val create(calls: _CommittedCalls) => _calls = calls

  fun schema(): String =>
    _calls.record('s')
    _CounterCodec.schema()

  fun encode(state: _Counter box, writer: buffered.Writer)
    : Array[ByteSeq] val
  =>
    _CounterCodec.encode(state, writer)

  fun decode(data: Array[U8] val): _Counter ? => _CounterCodec.decode(data)?
