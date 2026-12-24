use net = "net"
use time = "time"

actor _Accept is net.TCPListenerActor
  let _env: Env
  let _label: String
  let _job: _Job
  var _head: (_Inbound iso | None)
  var _socket: net.TCPListener = net.TCPListener.none()
  let _timers: time.Timers = time.Timers
  var _worker: (_Receive | None) = None
  embed _life: _Lifecycle = _Lifecycle(_Binding)

  new create(
    env: Env,
    label: String,
    job: _Job,
    port: U16,
    head: _Inbound iso)
  =>
    _env = env
    _label = label
    _job = job
    _head = consume head
    _timers(time.Timer(_Startup(this), time.Nanos.from_seconds(30)))
    match net.MakeMaxSpawn(1)
    | let limit: net.MaxSpawn =>
      _socket =
        net.TCPListener(
          net.TCPListenAuth(env.root),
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

  fun ref _on_accept(fd: U32): _Receive ? =>
    if not _life.accept() then error end
    let head: _Inbound iso =
      match _head = None
      | let value: _Inbound iso => consume value
      else error
      end
    let worker = _Receive(this, _env.root, fd, _job, consume head)
    _worker = worker
    dispose()
    worker

  be started() =>
    if not _life.started() then return end
    _timers.dispose()

  be finished(count: U64) =>
    if not _life.finished() then return end
    _env.out.print("records " + count.string())

  be startup_failed(reason: String) =>
    if _life.setup() then _fail(reason) end

  be failed(reason: String) => _fail(reason)

  fun ref _fail(reason: String) =>
    let listening = _life.listening()
    if not _life.fail() then return end
    _timers.dispose()
    if listening then _socket.close() end
    match _worker
    | let worker: _Receive => worker.dispose()
    end
    _env.err.print(_label + " / " + reason)
    _env.exitcode(1)
