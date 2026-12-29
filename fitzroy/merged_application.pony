class val MergedApplication[R: SourceMode = Plain]
  """
  A complete two-input application. Each run has independent state
  and connections.
  """
  let _start: _MergedLaunch

  new val _create(start: _MergedLaunch) => _start = start

  fun val _launch(env: Env, name: String) =>
    match \exhaustive\ _start.endpoints()
    | let reason: String =>
      env.err.print(name + " / config / " + reason)
      env.exitcode(1)
    | (let left: _Endpoints, let right: _Endpoints) =>
      _MergeRun(env, name, _start, left, right)
    end

  fun _binding(): _MergedLaunch => _start
