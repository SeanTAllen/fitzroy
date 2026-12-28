use files = "files"
use pt = "pony_test"

primitive \nodoc\ _TestDeclaration
  fun id(): String => "72656365697665722d31323334353637"
  fun lineage(): String => "6c696e656167652d3132333435363738"

  fun apply(
    receiver: String = _TestDeclaration.id(),
    host: String = "127.0.0.1",
    port: U16 = 0,
    source: String = "Input",
    stream: String = "stream",
    schema: String = "text",
    keys: USize = 10,
    state: (StateCodec[_Counter] | None) = _CounterCodec)
    : CommittedApplication
  =>
    let input = ReplaySourceConfig[String](_Word, host, port, stream)
    let pipe = Fitzroy.replay_source[String](source, input)
    let counts = pipe.key_by(_Word).to[String, _Counter](_Count, keys, state)
    Fitzroy.to_committed_sink[String](
      counts, _Sample[String](schema, ""), receiver)

class \nodoc\ iso _TestCommittedDeclaration is pt.UnitTest
  fun name(): String => "committed/declaration"

  fun apply(h: pt.TestHelper) ? =>
    let f = _TestDeclaration
    let app = f()
    let spec = app._spec("Job", "1") as _CommittedSpec
    h.assert_array_eq[U8](_ReceiverFixture.id(), spec.receiver)
    h.assert_eq[String]("text", spec.schema)
    h.assert_eq[String]("stream", spec.replay.stream_id)
    h.assert_array_eq[USize]([10], spec.replay.limits)
    let moved = f(where host = "::1", port = 456)
    match moved._prepare("Job", "1", f.lineage(), 999)
    | (let job: _CommittedSpec, let config: _Endpoints, let id: _Bytes) =>
      h.assert_array_eq[U8](_TestWorkerFixture.id(), id)
      h.assert_eq[String](spec.description, job.description)
      h.assert_eq[String]("::1", config.host)
      h.assert_eq[U16](456, config.port)
      h.assert_eq[String]("127.0.0.1", config.destination)
      h.assert_eq[U16](999, config.service)
      h.assert_eq[String]("Input", config.source)
    else error
    end
    let root = _ReceiverFixture.root(h)?
    let d = _SubDir(h, root, "worker")?
    let worker = _TestWorkerFixture
    let lineage = _CommittedStorage.init(d, spec, worker.gen()) as _Bytes
    let data = worker.bytes(spec, lineage, 0)?
    let other = _ReceiverHex(_ReceiverFixture.other())
    for changed in
      [ f(consume other); f(where stream = "other"); f(where keys = 11)
        f(where schema = "other"); f(where source = "other")
        f(where state = _SecondCodec) ].values()
    do
      _reject(h, d, data, changed, "Job", "1")?
    end
    _reject(h, d, data, app, "Other", "1")?
    _reject(h, d, data, app, "Job", "2")?
    worker.reject(_TestReserve(d, spec, worker.other())?)?
    worker.check(h, d, data)?
    worker.reserved(
      h, d, moved._spec("Job", "1") as _CommittedSpec, lineage, 1)?

  fun _reject(
    h: pt.TestHelper,
    d: files.FilePath,
    data: _Bytes,
    app: CommittedApplication,
    job: String,
    revision: String)
    ?
  =>
    let spec = app._spec(job, revision) as _CommittedSpec
    let f = _TestWorkerFixture
    _CommittedStorage.init(d, spec, f.gen()) as String
    f.check(h, d, data)?
    f.reject(_TestReserve(d, spec, f.id())?)?
    f.check(h, d, data)?

class \nodoc\ iso _TestCommittedValidation is pt.UnitTest
  fun name(): String => "committed/validation"

  fun apply(h: pt.TestHelper) ? =>
    let f = _TestDeclaration
    let app = f()
    for bad in
      [ ""; f.id().trim(1); f.id() + "0"; "00000000000000000000000000000000"
        "aBcdef0123456789abcdef0123456789"; "1234567890abcdef1234567890abcdeg" ]
      .values()
    do
      _fail(h, f(bad), "invalid receiver ID")?
      h.assert_eq[String](
        "invalid worker lineage", app._prepare("Job", "1", bad, 5) as String)
    end
    let offline = f(where host = "localhost")
    offline._spec("Job", "1") as _CommittedSpec
    h.assert_eq[String](
      "expected numeric source IP address",
      offline._prepare("Job", "1", f.lineage(), 5) as String)
    h.assert_eq[String](
      "receiver port must be nonzero",
      app._prepare("Job", "1", f.lineage(), 0) as String)
    h.assert_eq[String](
      "empty application revision", app._spec("Job", "") as String)
    _fail(h, f(where stream = ""), "empty stream id")?
    _fail(h, f(where schema = ""), "empty output codec schema")?
    let wide = String.from_array(_LedgerFixture.bytes(42, 1_048_576))
    _fail(h, f(where stream = wide + "!"), "stream id too large")?
    _fail(h, f(where stream = wide), "checkpoint description too large")?
    _fail(
      h,
      f(where schema = wide),
      "cannot construct committed output description")?
    let prefix = "stage 1 / Count / "
    _fail(h, f(where keys = 0), prefix + "max_keys must be positive")?
    _fail(h, f(where state = None), prefix + "missing state codec")?
    _fail(
      h,
      f(where state = _EmptySchemaCodec),
      prefix + "empty state codec schema")?

  fun _fail(h: pt.TestHelper, app: CommittedApplication, expected: String) ? =>
    h.assert_eq[String](expected, app._spec("Job", "1") as String)
    h.assert_eq[String](
      expected,
      app._prepare("Job", "1", _TestDeclaration.lineage(), 5) as String)

class \nodoc\ iso _TestCommittedInitOutput is pt.UnitTest
  fun name(): String => "committed/init-output"

  fun apply(h: pt.TestHelper) ? =>
    let root = _ReceiverFixture.root(h)?
    let d = _SubDir(h, root, "worker")?
    let app = _TestDeclaration()
    let spec = app._spec("Job", "1") as _CommittedSpec
    let f = _TestWorkerFixture
    let caps = recover val files.FileCaps end
    let restricted = files.FilePath.from(d, ".", caps)?
    let storage = "checkpoint / storage / "
    let denied: String = storage + "directory reservation failed"
    _case(h, root, restricted, [], "", denied)?
    f.check(h, d, [], 0)?
    f.reject(_TestReserve(d, spec, f.id())?)?
    let message = "worker / stdout / write failed"
    _case(h, root, d, [0], "", message)?
    let lineage = _CommittedStorage.init(d, spec) as _Bytes
    let text: String = _ReceiverHex(lineage) + "\n"
    _case(h, root, d, [2; 1; 1], text, None)?
    _case(h, root, d, [2; -1], text.trim(0, 2), message)?
    _case(h, root, d, [3; 0], text.trim(0, 3), message, true)?
    _case(h, root, d, [], text, "worker / stdout / close failed", true)?
    _case(h, root, d, [], text, None)?
    f.check(h, d, f.bytes(spec, lineage, 0)?)?
    let reserved = _TestReserve(d, spec, lineage)? as _ReservedWorker
    try _case(h, root, d, [], "", storage + "store locked")?
    else error
    then reserved.dispose()
    end
    _case(h, root, d, [], "", storage + "output already in use")?
    f.check(h, d, f.bytes(spec, lineage, 1)?)?

  fun _case(
    h: pt.TestHelper,
    root: files.FilePath,
    d: files.FilePath,
    limits: Array[ISize] val,
    expected: String,
    failure: (String | None),
    closed: Bool = false)
    ?
  =>
    let cap = _CommandCapture(root, limits, closed, "worker")?
    try
      let result = _TestDeclaration()._provision("Job", d, "1", cap.out)
      match \exhaustive\ failure
      | None => h.assert_true(result is None)
      | let err: String => h.assert_eq[String](err, result as String)
      end
      h.assert_eq[String](expected, cap.text()?)
      if not closed then h.assert_eq[I32](-1, cap.fd.fd()) end
    else error
    then cap.dispose()
    end

class \nodoc\ iso _TestCommittedIds is pt.UnitTest
  fun name(): String => "committed/ids"

  fun apply(h: pt.TestHelper) ? =>
    let gen =
      recover val
        pt.Generators.zip2[U64, U64](pt.Generators.u64(), pt.Generators.u64())
      end
    h.for_all[(U64, U64)](gen)(
      {(pair, check) ? =>
        (let a, let b) = pair
        let bytes: _Bytes =
          recover val
            Array[U8](16) .> push_u64(a) .> push_u64(b)
          end
        let text: String = _ReceiverHex(bytes)
        if (a == 0) and (b == 0) then
          check.assert_error({()? => _ParseId(text)? })
        else
          check.assert_eq[USize](32, text.size())
          check.assert_array_eq[U8](bytes, _ParseId(text)?)
        end
      })?
