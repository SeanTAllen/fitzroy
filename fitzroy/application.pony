class val Application[R: SourceMode = Plain]
  """
  A complete pipeline. You can run the same application more than once.
  Each run uses independent connections.
  """
  let _start: _Launch
  let _codecs: _Registrations

  new val _create(start: _Launch, codecs: _Registrations = _Registrations) =>
    _start = start
    _codecs = codecs

  fun with_codec[A: Any val](codec: Codec[A]): Application[R] =>
    """
    Return a new application with a codec for A. Register each custom
    stream type once. String and Array[U8] val have built-in codecs.
    Local and recoverable single-worker runs ignore registrations.
    """
    Application[R]._create(_start, _codecs.push(_Registered[A](codec)))

  fun _label(name: String): String => _start.label(name)

  fun _launch(env: Env, name: String) => _start(env, name)

  fun _launch_recoverable(
    env: Env,
    name: String,
    checkpoint: CheckpointConfig)
  =>
    _ReplayLaunch.start(env, name, _start, checkpoint)

  fun _prepare_recoverable(
    name: String,
    checkpoint: CheckpointConfig,
    max_entries: USize = 64,
    max_bytes: USize = 262_144,
    ops: (_StoreOps iso | None) = None)
    : ((_Endpoints, _ReplaySession iso^) | String)
  =>
    _ReplayLaunch.prepare(
      name, _start, checkpoint, max_entries, max_bytes, consume ops)

  fun _edges(): (Array[_Edge] val | String) =>
    let launch = _start
    let codecs = _codecs
    recover val launch.edges(codecs) end

  fun _prepare(): (_Routes | String) =>
    match \exhaustive\ _edges()
    | let entries: Array[_Edge] val => _Routes(_start, entries)
    | let reason: String => reason
    end

  fun _job(name: String, revision: String): (_Job | String) =>
    if revision.size() == 0 then return "empty application revision" end
    let routes =
      match \exhaustive\ _prepare()
      | let value: _Routes => value
      | let reason: String => return reason
      end
    match \exhaustive\ _start.endpoints()
    | let config: _Endpoints =>
      try _Job(name, revision, config, routes)?
      else "job description too large"
      end
    | let reason: String => reason
    end

  fun _checkpoint_spec(name: String, revision: String)
    : (_CheckpointSpec | String)
  =>
    _start.checkpoint_spec(name, revision)
