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
  var _peer_port: U16 = 0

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
    match status
    | let requested: U16 =>
      _peer_port = port
      let parts = _Partitions.pair(job.routes, false)
      _status = _StatusListener(env.root, this, requested, parts)
    else _listen(port)
    end

  be status_lost() =>
    _env.err.print(_label + " / status / listener closed")

  be status_bound(port: U16) =>
    if _status is None then return end
    match _job
    | let plain: _Job =>
      if not _StatusPort.available(port, plain.endpoints, _peer_port) then
        _fail("status / port conflict")
        return
      end
    else
      _Unreachable()
      return
    end
    _env.out.print("status 127.0.0.1 " + port.string())
    _env.out.flush()
    _listen(_peer_port)

  be entity_count_query(client: _StatusClient) =>
    if _life.status() is _Finished then
      client.dispose()
      return
    end
    match _worker
    | let worker: _Receive => worker.entity_count_query(client)
    | None => client.entities(None)
    else client.dispose()
    end

  be source_ids_query(client: _StatusClient) =>
    if _life.status() is _Finished then client.dispose()
    else client.sources(None)
    end

  be status_query(client: _StatusClient) =>
    client.reply(_life.status(), true)

  fun ref _stop_status() =>
    match _status = None
    | let listener: _StatusListener => listener.stop()
    end

  new merged(
    env: Env,
    label: String,
    job: _MergeJob,
    port: U16,
    heads: _MergeHeads iso)
  =>
    _env = env
    _label = label
    _job = job
    _head = consume heads
    _listen(port)

  new coordinated(
    env: Env,
    label: String,
    job: _CoordinatedJob,
    port: U16,
    session: _ListenerSession iso)
  =>
    _env = env
    _label = label
    _job = job
    _head = consume session
    _listen(port)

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
    | let _: _Job => if not _life.drained() then return end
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
