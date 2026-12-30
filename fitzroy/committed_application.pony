use files = "files"

class val CommittedApplication
  """
  A replayable pipeline that commits output to one Fitzroy receiver.
  Use Fitzroy.to_committed_sink to create it. For one worker, call
  Fitzroy.init_committed_application and save the worker lineage for
  Fitzroy.build_committed_application or
  Fitzroy.build_committed_application_with_status.
  For two workers, start with
  Fitzroy.init_committed_connector and Fitzroy.init_committed_listener.
  Use the shared cluster ID for Fitzroy.build_committed_pair or
  Fitzroy.build_committed_pair_with_status.
  """
  let _terminal: _CommittedDefinition
  let _codecs: _Registrations

  new val _create(
    terminal: _CommittedDefinition,
    codecs: _Registrations = _Registrations)
  =>
    _terminal = terminal
    _codecs = codecs

  fun with_codec[A: Any val](codec: Codec[A]): CommittedApplication =>
    """
    Return a new application with a transfer codec for A. Register each
    custom stream type once before you provision or run a pair. String
    and Array[U8] val have built-in codecs. Both workers need the same
    codec schemas. These registrations do not change the sink encoding.
    Single-worker runs ignore them.
    """
    CommittedApplication._create(_terminal, _codecs.push(_Registered[A](codec)))

  fun _partitions(): _Partitions => _terminal.partitions()

  fun _registrations(): _Registrations => _codecs

  fun _label(name: String): String => name + " / " + _terminal.source()

  fun _routes(codecs: _Registrations): (_CommittedRoutes | String) =>
    _terminal.routes(codecs)

  fun _spec(name: String, revision: String): (_CommittedSpec | String) =>
    _terminal.spec(name, revision)

  fun _pair_identity(
    name: String,
    revision: String,
    role: _CoordRole,
    codecs: _Registrations,
    cut: (USize | None) = None)
    : (_PairIdentity | String)
  =>
    _terminal.identity(name, revision, role, codecs, cut)

  fun _coordinated(
    name: String,
    revision: String,
    role: _CoordRole,
    every_frames: U64,
    receiver_port: U16,
    codecs: _Registrations,
    cut: (USize | None) = None,
    status: (U16 | None) = None)
    : (_PairSetup | String)
  =>
    _terminal.coordinated(
      name, revision, role, every_frames, receiver_port, codecs, cut, status)

  fun _provision(
    name: String,
    directory: files.FilePath,
    revision: String,
    output: _ReceiverStdout)
    : (String | None)
  =>
    let result =
      match \exhaustive\ _spec(name, revision)
      | let problem: String => "config / " + problem
      | let job: _CommittedSpec =>
        match \exhaustive\ _CommittedStorage.init(directory, job)
        | _StoreLocked => "checkpoint / storage / store locked"
        | let reason: String => reason
        | let id: _Bytes => output.write([_ReceiverHex(id); "\n"])
        end
      end
    output.finish(result)

  fun _prepare(
    name: String,
    revision: String,
    lineage: String,
    receiver_port: U16)
    : ((_CommittedSpec, _Endpoints, _Bytes) | String)
  =>
    let expected =
      try _ParseId(lineage)?
      else return "invalid worker lineage"
      end
    let endpoints =
      match \exhaustive\ _terminal.endpoints(receiver_port)
      | let config: _Endpoints => config
      | let problem: String => return problem
      end
    match \exhaustive\ _spec(name, revision)
    | let spec: _CommittedSpec => (spec, endpoints, expected)
    | let reason: String => reason
    end
