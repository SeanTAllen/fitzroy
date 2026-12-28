use files = "files"

class val CommittedApplication
  """
  A replayable pipeline that commits output to one Fitzroy receiver.
  Use Fitzroy.to_committed_sink to create it. Provision the worker once
  with Fitzroy.init_committed_application. Use the saved worker lineage
  for every call to Fitzroy.build_committed_application.
  """
  let _terminal: _CommittedDefinition

  new val _create(terminal: _CommittedDefinition) => _terminal = terminal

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
    cut: (USize | None) = None)
    : (_CommittedCoordSpec | String)
  =>
    _terminal.coordinated(
      name, revision, role, every_frames, receiver_port, codecs, cut)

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
