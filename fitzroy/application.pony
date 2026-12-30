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

  fun _launch(env: Env, name: String, status: (U16 | None) = None) =>
    _start(env, name, status)

  fun _launch_recoverable(
    env: Env,
    name: String,
    checkpoint: CheckpointConfig,
    status: (U16 | None) = None)
  =>
    _ReplayLaunch.start(env, name, _start, checkpoint, status)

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

  fun _coordinated_job(
    name: String,
    revision: String,
    every_frames: U64,
    cut_index: (USize | None) = None)
    : (_CoordinatedJob | String)
  =>
    if every_frames == 0 then return "checkpoint interval must be positive" end
    (let routes, let cut, let source, let desc, let stages) =
      match \exhaustive\ _resolve_coordinated(revision, cut_index)
      | (let r: _Routes, let c: USize, let s: String,
        let d: _ReplaySourceDesc, let st: Array[_CheckpointStage] val)
      =>
        (r, c, s, d, st)
      | let reason: String => return reason
      end
    _build_coordinated_job(
      name, revision, source, desc, every_frames, cut, routes, stages)

  fun _coordinated_spec(
    name: String,
    revision: String,
    role: _CoordRole,
    cut_index: (USize | None) = None)
    : (_CoordinatedSpec | String)
  =>
    (let routes, let cut, let source, let desc, let stages) =
      match \exhaustive\ _resolve_coordinated(revision, cut_index)
      | (let r: _Routes, let c: USize, let s: String,
        let d: _ReplaySourceDesc, let st: Array[_CheckpointStage] val)
      =>
        (r, c, s, d, st)
      | let reason: String => return reason
      end
    _CoordinatedDescribe.build_spec(
      name, revision, source, desc, role, cut, routes, stages)

  fun _coordinated_bundle(
    name: String,
    revision: String,
    role: _CoordRole,
    every_frames: U64,
    cut_index: (USize | None) = None)
    : ((_CoordinatedJob, _CoordinatedSpec) | String)
  =>
    if every_frames == 0 then return "checkpoint interval must be positive" end
    (let routes, let cut, let source, let desc, let stages) =
      match \exhaustive\ _resolve_coordinated(revision, cut_index)
      | (let r: _Routes, let c: USize, let s: String,
        let d: _ReplaySourceDesc, let st: Array[_CheckpointStage] val)
      =>
        (r, c, s, d, st)
      | let reason: String => return reason
      end
    let job =
      match \exhaustive\
        _build_coordinated_job(
          name, revision, source, desc, every_frames, cut, routes, stages)
      | let built: _CoordinatedJob => built
      | let reason: String => return reason
      end
    let spec =
      match \exhaustive\
        _CoordinatedDescribe.build_spec(
          name, revision, source, desc, role, cut, routes, stages)
      | let built: _CoordinatedSpec => built
      | let reason: String => return reason
      end
    (job, spec)

  fun _resolve_coordinated(
    revision: String,
    cut_index: (USize | None))
    : ((_Routes, USize, String, _ReplaySourceDesc,
      Array[_CheckpointStage] val) | String)
  =>
    if revision.size() == 0 then return "empty application revision" end
    let routes =
      match \exhaustive\ _prepare()
      | let value: _Routes => value
      | let reason: String => return reason
      end
    let cut =
      match \exhaustive\ cut_index
      | let idx: USize =>
        if idx >= routes.edges.size() then return "invalid cut index" end
        idx
      | None => routes.preferred()
      end
    match \exhaustive\ _start.coordinated_parts(revision)
    | (let source: String, let desc: _ReplaySourceDesc,
      let stages: Array[_CheckpointStage] val)
    =>
      (routes, cut, source, desc, stages)
    | let reason: String => reason
    end

  fun _build_coordinated_job(
    name: String,
    revision: String,
    source: String,
    desc: _ReplaySourceDesc,
    every_frames: U64,
    cut: USize,
    routes: _Routes,
    stages: Array[_CheckpointStage] val)
    : (_CoordinatedJob | String)
  =>
    match \exhaustive\ _start.endpoints()
    | let config: _Endpoints =>
      try
        _CoordinatedJob(
          name,
          revision,
          source,
          desc,
          every_frames,
          cut,
          config,
          routes,
          stages)?
      else "job description too large"
      end
    | let reason: String => reason
    end
