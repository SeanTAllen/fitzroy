// Bind status first so a failed bind cannot open any data connections.
actor _MergeStatus is _StatusOwner
  let _env: Env
  let _name: String
  let _left: _Endpoints
  let _right: _Endpoints
  let _listener: _StatusListener
  var _state: (_MergedLaunch | _MergeRun | None)

  new create(
    env: Env,
    name: String,
    launch: _MergedLaunch,
    left: _Endpoints,
    right: _Endpoints,
    port: U16)
  =>
    _env = env
    _name = name
    _left = left
    _right = right
    _state = launch
    _listener = _StatusListener(env.root, this, port, launch.partitions(None))

  be status_bound(port: U16) =>
    match _state
    | let launch: _MergedLaunch =>
      if not _StatusPort.merged(port, _left, _right, 0) then
        _fail("status / port conflict")
        return
      end
      _env.out.print("status 127.0.0.1 " + port.string())
      _env.out.flush()
      _state = _MergeRun(_env, _name, launch, _left, _right, _listener)
    end

  fun _label(): String =>
    _name + " / " + _left.source + " + " + _right.source

  be failed(reason: String) =>
    match _state
    | let _: _MergedLaunch => _fail(reason)
    end

  fun ref _fail(reason: String) =>
    _state = None
    _listener.stop()
    _env.err.print(_label() + " / " + reason)
    _env.exitcode(1)

  be status_lost() =>
    _env.err.print(_label() + " / status / listener closed")

  be status_query(client: _StatusClient) => _query(client, _ClusterQuery)
  be source_ids_query(client: _StatusClient) => _query(client, _SourceIdsQuery)

  be entity_count_query(client: _StatusClient) =>
    _query(client, _EntityCountQuery)

  fun _query(client: _StatusClient, request: _WorkerQuery) =>
    match _state
    | let run: _MergeRun => run.query(client, request)
    else client.dispose()
    end
