use m = "msgpack"
use pt = "pony_test"

primitive \nodoc\ _PairContract
  fun apply(
    app: CommittedApplication,
    role: _CoordRole = _CoordConnectorRole,
    cut: (USize | None) = None,
    name: String = "Job",
    revision: String = "1",
    every: U64 = 4,
    port: U16 = 999,
    codecs: _Registrations = _Registrations)
    : _CommittedCoordSpec ?
  =>
    let pair =
      app._coordinated(name, revision, role, every, port, codecs, cut)
        as _PairSetup
    pair._1

  fun setup(
    app: CommittedApplication,
    role: _CoordRole,
    cut: (USize | None),
    status: (U16 | None))
    : _PairSetup ?
  =>
    app._coordinated("Job", "1", role, 4, 999, _Registrations, cut, status)
      as _PairSetup

  fun identity(
    app: CommittedApplication,
    role: _CoordRole,
    cut: (USize | None) = None,
    codecs: _Registrations = _Registrations)
    : _PairIdentity ?
  =>
    app._pair_identity("Job", "1", role, codecs, cut) as _PairIdentity

  fun hello(from: _CoordPeerJob, to: _CoordPeerJob): _CoordMessage ? =>
    let empty = _ListenerDiskState(None, None, None)
    let chunks = _CoordLinkCodec(from).encode(_CoordHello(empty))?
    _CoordLinkCodec(to).decode(_CutExample.unpack(chunks)?, m.ZeroCopyReader)?

class \nodoc\ iso _TestPairContract is pt.UnitTest
  fun name(): String => "committed/coord/identity"

  fun apply(h: pt.TestHelper) ? =>
    let f = _TestDeclaration
    let app = f()
    let make = _PairContract
    let spec = make(app)?
    let peer = make(app, _CoordListenerRole)?
    let explicit = make(app, _CoordConnectorRole, 2)?
    for side in [spec; peer].values() do
      let offline = make.identity(app, side.role)?
      h.assert_true(side.role is offline.role)
      h.assert_eq[String](side.description, offline.description)
      h.assert_array_eq[U8](side.spec_digest, offline.spec_digest)
      let named =
        app._pair_identity("Job2", "2", side.role, _Registrations)
          as _PairIdentity
      let renamed = make(app, side.role where name = "Job2", revision = "2")?
      h.assert_eq[String](named.description, renamed.description)
      h.assert_array_eq[U8](named.spec_digest, renamed.spec_digest)
      let moved = make(app, side.role where every = 1, port = 44)?
      h.assert_eq[String](offline.description, moved.description)
      h.assert_array_eq[U8](offline.spec_digest, moved.spec_digest)
    end
    h.assert_eq[USize](2, spec.cut_index)
    h.assert_eq[U64](4, spec.every_frames)
    h.assert_eq[U16](999, peer.endpoints.service)
    h.assert_eq[U16](0, spec.endpoints.port)
    h.assert_eq[String]("127.0.0.1", peer.endpoints.destination)
    h.assert_eq[String](spec.description, explicit.description)
    h.assert_eq[String](spec.wire_description, explicit.wire_description)
    h.assert_eq[String](spec.wire_description, peer.wire_description)
    h.assert_ne[String](spec.description, peer.description)
    h.assert_array_eq[U8](
      _DigestBytes.sha256(spec.description)?, spec.spec_digest)
    h.assert_false(_DigestBytes.equal(spec.spec_digest, peer.spec_digest))
    make.hello(peer, spec)? as _CoordHello
    let expansion = _CutExample()
    let preferred = make(expansion)?
    let first = make(expansion where cut = 1)?
    h.assert_eq[USize](1, preferred.cut_index)
    h.assert_eq[String](first.description, preferred.description)
    h.assert_eq[String](first.wire_description, preferred.wire_description)
    let local = app._spec("Job", "1") as _CommittedSpec
    h.assert_ne[String](local.description, spec.description)
    let input = ReplaySourceConfig[String](_Word, "127.0.0.1", 0, "stream")
    let plain = Fitzroy.replay_source[String]("Input", input)
      .key_by(_Word)
      .to[String, _Counter](_Count, 10, _CounterCodec)
      .to_sink(TCPSinkConfig[String](_Text, "127.0.0.1", 999))
    (let raw, let disk) =
      plain._coordinated_bundle("Job", "1", _CoordConnectorRole, 4, 2)
        as (_CoordinatedJob, _CoordinatedSpec)
    h.assert_ne[String](disk.description, spec.description)
    h.assert_ne[String](raw.wire_description, spec.wire_description)
    h.assert_eq[String](
      _CommittedDescribe(disk.description, spec.receiver, "text")?,
      spec.description)
    h.assert_eq[String](
      _CommittedDescribe(raw.wire_description, spec.receiver, "text")?,
      spec.wire_description)
    make.hello(peer, raw)? as _CoordMismatch
    make.hello(raw, spec)? as _CoordMismatch

    let relocated = make(f(where host = "::1"))?
    h.assert_eq[String]("::1", relocated.endpoints.host)
    for moved in
      [ relocated; make(f(where port = 123))?
        make(app where port = 1000)?; make(app where every = 5)? ].values()
    do
      _different(h, spec, moved, false)?
    end
    let other = _ReceiverHex(_ReceiverFixture.other())
    for changed in
      [ make(app where name = "Job2")?; make(app where revision = "2")?
        make(app where cut = 1)?; make(f(consume other))?
        make(f(where stream = "new"))?; make(f(where source = "Other"))?
        make(f(where schema = "new"))?; make(f(where keys = 9))?
        make(f(where state = _SecondCodec))? ].values()
    do
      _different(h, spec, changed, true)?
    end

    let src = ReplaySourceConfig[U8](_CutByte, "127.0.0.1", 0, "s")
    let pipe = Fitzroy.replay_source[U8]("Input", src)
    let bytes = Fitzroy.to_committed_sink[U8](pipe, _CutFinal, f.id())
    let a = _Registrations.push(_Registered[U8](_CutWire))
    let b = _Registrations.push(_Registered[U8](_Sample[U8]("alt", 0)))
    // Both jobs cut before decoding. They must still agree on the U8 edge.
    _different(
      h,
      make(bytes where cut = 0, codecs = a)?,
      make(bytes where cut = 0, codecs = b)?,
      false)?

    let registered = make.identity(bytes, _CoordConnectorRole, 0, a)?
    h.assert_eq[String](
      make(bytes where cut = 0, codecs = b)?.description,
      registered.description)

    let cid = _TestWorkerFixture.id()
    let expected = _LedgerBinding(_ReceiverFixture.id(), cid, "stream", "text")?
    for job in [spec; peer; relocated].values() do
      h.assert_true(expected.matches(job.binding(cid)?))
      h.assert_false(expected.matches(job.binding(_TestWorkerFixture.other())?))
    end
    h.assert_error({()? => spec.binding([])? })

  fun _different(
    h: pt.TestHelper,
    base: _CommittedCoordSpec,
    other: _CommittedCoordSpec,
    disk: Bool)
    ?
  =>
    h.assert_eq[Bool](disk, base.description != other.description)
    h.assert_eq[Bool](
      disk, not _DigestBytes.equal(base.spec_digest, other.spec_digest))
    h.assert_ne[String](base.wire_description, other.wire_description)
    _PairContract.hello(other, base)? as _CoordMismatch

class \nodoc\ iso _TestPairValidation is pt.UnitTest
  fun name(): String => "committed/coord/validation"

  fun apply(h: pt.TestHelper) ? =>
    let f = _TestDeclaration
    let app = f()
    _reject(h, "invalid receiver ID", f("bad"))?
    _reject(h, "empty stream id", f(where stream = ""))?
    _reject(h, "empty output codec schema", f(where schema = ""))?
    _reject(h, "expected numeric source IP address", f(where host = "bad"))?
    _reject(
      h, "stage 1 / Count / missing state codec", f(where state = None))?
    _reject(h, "empty application revision", app where revision = "")?
    _reject(h, "receiver port must be nonzero", app where port = 0)?
    _reject(h, "checkpoint interval must be positive", app where every = 0)?
    _reject(h, "invalid cut index", app where cut = 5)?
    _reject(
      h,
      "expected numeric source IP address",
      f(where host = "bad")
      where port = 0)?
    _reject(h, "invalid receiver ID", f("bad") where port = 0)?
    _reject(
      h, "checkpoint interval must be positive", f("bad") where every = 0)?
    _reject(
      h, "receiver port must be nonzero", app where revision = "", port = 0)?
    let bad = _Registrations.push(_Registered[String](_StringCodec))
    h.assert_eq[String](
      "duplicate codec for type / fitzroy/string/1 / fitzroy/string/1",
      app._coordinated("Job", "1", _CoordListenerRole, 1, 1, bad) as String)

    h.assert_eq[String](
      "duplicate codec for type / fitzroy/string/1 / fitzroy/string/1",
      app._pair_identity("Job", "1", _CoordListenerRole, bad) as String)

    // Above 65,535 bytes, the schema length stays four bytes wide.
    let pad = String.from_array(_LedgerFixture.bytes(42, 70_000))
    let seed = _PairContract(f(where schema = pad))?
    let size = (1_048_576 - seed.wire_description.size()) + pad.size()
    let schema = String.from_array(_LedgerFixture.bytes(42, size))
    let large = f(where schema = schema)
    let spec = _PairContract(large)?
    let peer = _PairContract(large, _CoordListenerRole)?
    h.assert_eq[USize](1_048_576, spec.wire_description.size())
    _PairContract.hello(peer, spec)? as _CoordHello
    let overflow = "cannot construct coordinated committed output description"
    let wire = f(where schema = schema + "!")
    h.assert_eq[String](
      overflow,
      wire._coordinated(
        "Job", "1", _CoordConnectorRole, 4, 999, _Registrations) as String)
    let offline = _PairContract.identity(wire, _CoordConnectorRole)?
    h.assert_eq[USize](spec.description.size() + 1, offline.description.size())
    let extra = 1_048_576 - spec.description.size()
    let disk = String.from_array(_LedgerFixture.bytes(42, size + extra))
    let exact =
      _PairContract.identity(f(where schema = disk), _CoordConnectorRole)?
    h.assert_eq[USize](1_048_576, exact.description.size())
    _reject(h, overflow, f(where schema = disk + "!"))?

  fun _reject(
    h: pt.TestHelper,
    reason: String,
    app: CommittedApplication,
    revision: String = "1",
    port: U16 = 999,
    every: U64 = 4,
    cut: (USize | None) = None)
    ?
  =>
    let result =
      app._coordinated(
        "Job", revision, _CoordConnectorRole, every, port, _Registrations, cut)
    h.assert_eq[String](reason, result as String)
    if (every > 0) and (port > 0) then
      let offline =
        app._pair_identity(
          "Job", revision, _CoordConnectorRole, _Registrations, cut)
      h.assert_eq[String](reason, offline as String)
    end
