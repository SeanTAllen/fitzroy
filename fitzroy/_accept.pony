use net = "net"
use time = "time"

actor _Accept is net.TCPListenerActor
  let _env: Env
  let _label: String
  let _job: (_PlainJob | _CoordinatedJob)
  var _head: (_Inbound iso | _MergeHeads iso | _ListenerSession iso | None)
  var _socket: net.TCPListener = net.TCPListener.none()
  embed _startup: _Startup = _Startup(this)
  var _worker: (_Receive | _CoordReceive | None) = None
  embed _life: _Lifecycle = _Lifecycle(_Binding)
  var _status: (_StatusListener | None) = None
  var _pending_peer: ((_Endpoints, U16) | None) = None

  new create(
    env: Env,
    label: String,
    job: _Job,
    port: U16,
    head: _Inbound iso,
    status: (U16 | None) = None)
  =>
    _env = env
    _label = label
    _job = job
    _head = consume head
    _start(job, port, status)

  fun ref _start(
    job: (_PlainJob | _CoordinatedJob),
    port: U16,
    status: (U16 | None))
  =>
    match status
    | let requested: U16 =>
      (let endpoints, let parts) =
        match \exhaustive\ job
        | let plain: _Job =>
          let routes = plain.routes
          let parts = _Partitions.pair(routes.edges, false, routes.preferred())
          (plain.endpoints, parts)
        | let dual: _MergeJob =>
          (dual.endpoints, dual.launch.partitions(_RightInput))
        | let pair: _CoordinatedJob =>
          let parts = _Partitions.pair(pair.routes.edges, false, pair.cut_index)
          (pair.endpoints, parts)
        end
      _pending_peer = (endpoints, port)
      _status = _StatusListener(_env.root, this, requested, parts)
    else _listen(port)
    end

  be status_lost() =>
    _env.err.print(_label + " / status / listener closed")

  be status_bound(port: U16) =>
    if _status is None then return end
    match _pending_peer = None
    | (let endpoints: _Endpoints, let service: U16) =>
      let available =
        match _job
        | let pair: _MergeJob =>
          _StatusPort.merged(port, endpoints, pair.right, service)
        else _StatusPort.available(port, endpoints, service)
        end
      if not available then
        _fail("status / port conflict")
        return
      end
      _env.out.print("status 127.0.0.1 " + port.string())
      _env.out.flush()
      _listen(service)
    end

  be entity_count_query(client: _StatusClient) =>
    if _life.status() is _Finished then
      client.dispose()
      return
    end
    match \exhaustive\ _worker
    | let worker: _Receive => worker.entity_count_query(client)
    | let worker: _CoordReceive => worker.entity_count_query(client)
    | None =>
      match _job
      | let _: _CoordinatedJob => client.dispose()
      else client.entities(None)
      end
    end

  be source_ids_query(client: _StatusClient) =>
    if _life.status() is _Finished then
      client.dispose()
      return
    end
    match (_job, _worker)
    | (let _: _MergeJob, let worker: _Receive) =>
      worker.merge_query(client, _SourceIdsQuery)
    else client.sources(None)
    end

  be status_query(client: _StatusClient) =>
    match (_job, _worker)
    | (let _: _MergeJob, let worker: _Receive)
      if _life.status() isnt _Finished =>
      worker.merge_query(client, _ClusterQuery)
    else client.reply(_life.status(), true)
    end

  fun ref _stop_status() =>
    match _status = None
    | let listener: _StatusListener => listener.stop()
    end

  new merged(
    env: Env,
    label: String,
    job: _MergeJob,
    port: U16,
    heads: _MergeHeads iso,
    status: (U16 | None) = None)
  =>
    _env = env
    _label = label
    _job = job
    _head = consume heads
    _start(job, port, status)

  new coordinated(
    env: Env,
    label: String,
    job: _CoordinatedJob,
    port: U16,
    session: _ListenerSession iso,
    status: (U16 | None) = None)
  =>
    _env = env
    _label = label
    _job = job
    _head = consume session
    _start(job, port, status)

  fun ref _listen(port: U16) =>
    _startup.start()
    match net.MakeMaxSpawn(1)
    | let limit: net.MaxSpawn =>
      _socket =
        net.TCPListener(
          net.TCPListenAuth(_env.root),
          "127.0.0.1",
          port.string(),
          this where limit = limit)
    else _Unreachable()
    end

  fun ref _listener(): net.TCPListener => _socket

  fun ref _on_listening() =>
    if not _life.bound() then
      _socket.close()
      return
    end
    try
      (_, let port) = _socket.local_address().name()?
      _env.out.print("peer 127.0.0.1 " + port)
      _env.out.flush()
    else
      _fail("peer / cannot read listener address")
    end

  fun ref _on_listen_failure() => _fail("peer / listen failed")

  fun ref _on_closed() =>
    if _life.listening() then _fail("peer / listener closed") end

  fun ref _on_accept(fd: U32): (_Receive | _CoordReceive) ? =>
    if not _life.accept() then error end
    let worker =
      match (_job, _head = None)
      | (let job: _Job, let head: _Inbound iso) =>
        _Receive(this, _env.root, fd, job, consume head)
      | (let job: _MergeJob, let heads: _MergeHeads iso) =>
        _Receive.merged(this, _env, fd, job, consume heads)
      | (let job: _CoordinatedJob, let session: _ListenerSession iso) =>
        _CoordReceive(this, _env.root, fd, job, consume session)
      else
        _Unreachable()
        error
      end
    _worker = worker
    dispose()
    worker

  be opening_sink() =>
    if _life.starting() then _startup.start() end

  be started() =>
    if not _life.started() then return end
    _startup.dispose()

  be draining() => _life.drain()

  be finished(count: U64) =>
    match _job
    | let _: (_Job | _CoordinatedJob) =>
      if not _life.drained() then return end
    else
      if not _life.finished() then return end
    end
    _stop_status()
    _env.out.print("records " + count.string())

  be suspend_startup() =>
    if _life.setup() then _startup.suspend() end

  be expired(timer: time.Timer tag, fired: Bool) =>
    match _startup.expired(timer, fired)
    | let reason: String => _fail(reason)
    end

  be failed(reason: String) => _fail(reason)

  fun ref _fail(reason: String) =>
    let listening = _life.listening()
    if not _life.fail() then return end
    _stop_status()
    _startup.dispose()
    if listening then _socket.close() end
    match _head = None
    | let session: _ListenerSession iso => session.dispose()
    end
    match _worker
    | let worker: (_Receive | _CoordReceive) => worker.dispose()
    end
    _env.err.print(_label + " / " + reason)
    _env.exitcode(1)
