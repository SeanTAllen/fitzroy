class val MergedApplication[R: SourceMode = Plain]
  """
  A complete two-input application. Each run has independent state
  and connections.
  """
  let _start: _MergedLaunch
  let _codecs: _Registrations

  new val _create(
    start: _MergedLaunch,
    codecs: _Registrations = _Registrations)
  =>
    _start = start
    _codecs = codecs

  fun with_codec[A: Any val](codec: Codec[A]): MergedApplication[R] =>
    """
    Register a stream type for both workers. Register each custom type
    once, including types that stay on one worker. Fitzroy supplies
    codecs for String and Array[U8] val. Local runs ignore registrations.
    """
    MergedApplication[R]._create(_start, _codecs.push(_Registered[A](codec)))

  fun _job(name: String, revision: String): (_MergeJob | String) =>
    _PrepareMerge(name, revision, _start, _codecs)

  fun val _launch(env: Env, name: String, status: (U16 | None) = None) =>
    match \exhaustive\ _start.endpoints()
    | let reason: String =>
      env.err.print(name + " / config / " + reason)
      env.exitcode(1)
    | (let left: _Endpoints, let right: _Endpoints) =>
      match status
      | let port: U16 => _MergeStatus(env, name, _start, left, right, port)
      else _MergeRun(env, name, _start, left, right)
      end
    end

  fun _binding(): _MergedLaunch => _start
