use bp = "backpressure"
use buffered = "buffered"
use files = "files"
use net = "net"
use proc = "process"

primitive \nodoc\ _Handover
  fun apply(env: Env) =>
    try
      if (env.args.size() == 4) and (env.args(2)? == "peer") then
        env.input(_ComputePeer(env, env.args(3)?))
      else
        _SourceOwner(env)
      end
    else env.exitcode(2)
    end

class \nodoc\ iso _PeerOutput is proc.ProcessNotify
  let _owner: _SourceOwner
  var _size: USize = 0

  new iso create(owner: _SourceOwner) => _owner = owner

  fun ref stdout(pm: proc.ProcessMonitor ref, data: Array[U8] iso) =>
    _size = _size + data.size()
    if _size > _TransferBatch.limit() then
      _owner.failed()
    else
      _owner.receive(consume data)
    end

  fun ref stderr(pm: proc.ProcessMonitor ref, data: Array[U8] iso) =>
    _owner.failed()

  fun ref failed(pm: proc.ProcessMonitor ref, reason: proc.ProcessError) =>
    _owner.failed()

  fun ref dispose(p: proc.ProcessMonitor ref, status: proc.ProcessExitStatus) =>
    if status == proc.Exited(0) then _owner.finished() else _owner.failed() end

actor \nodoc\ _SourceOwner is
  (net.TCPConnectionActor & net.ClientLifecycleEventReceiver)
  let _env: Env
  var _child: (proc.ProcessMonitor | None) = None
  var _store: (_CheckpointStore | None) = None
  var _interval: (_Interval | None) = None
  var _socket: net.TCPConnection = net.TCPConnection.none()
  var _running: Bool = false
  var _closed: Bool = false
  let _response: buffered.Reader = buffered.Reader
  var _results: _Bytes = []
  var _ack: Bool = false
  var _sent: Bool = false

  new create(env: Env) =>
    _env = env
    try
      let auth = files.FileAuth(env.root)
      let path = files.FilePath(auth, env.args(0)?)
      let mode = env.args(3)?
      let args: Array[String] val =
        [path.path; "--handover"; "peer"; mode; "--ponymaxthreads=1"]
      let child =
        proc.StartProcess(
          proc.StartProcessAuth(env.root),
          bp.ApplyReleaseBackpressureAuth(env.root),
          _PeerOutput(this),
          path,
          args,
          []) as proc.ProcessMonitor
      _child = child
      let dir = files.FilePath(auth, env.args(2)?)
      let store = _StorageHelper._open_store(env, dir)?
      _store = store
      let driver =
        _StorageHelper._restore_store(env, store, _TransferBatch.spec()?)?
      env.out.print("position " + driver.completed().string())
      env.out.flush()
      let data = _ReadAllBytes(files.FilePath(auth, env.args(4)?))?
      let run =
        _Interval(driver, env.args(5)?.u64()?, env.args(6)?.usize()?, data)?
      _interval = run
      child.write(run.load)
    else _fail("open")
    end

  be receive(bytes: _Bytes) =>
    if _closed then return end
    _response.append(bytes)
    if _running or (_response.size() < 20) then return end
    try
      let run = _interval as _Interval
      if (_response.size() != 20) or (_response.u64_be()? != run.start) or
        (_response.u64_be()? != run.finish) or
        (_response.u32_be()?.usize() != run.loaded)
      then
        error
      end
      let child = _child as proc.ProcessMonitor
      _env.out.print("loaded " + run.loaded.string())
      _env.out.flush()
      if _env.args(3)? == "hold" then return end
      _running = true
      child.write(run.work)
      child.done_writing()
      run.local_work()?
    else _fail("load")
    end

  be failed() => _fail("peer")

  be finished() =>
    if _closed then return end
    _child = None
    try
      if not _running then error end
      let run = _interval as _Interval
      let bytes: _Bytes = _response.block(_response.size())?
      let results = run.join(bytes)?
      run.report(_env)
      _socket =
        net.TCPConnection.client(
          net.TCPConnectAuth(_env.root),
          "127.0.0.1",
          _env.args(7)?,
          "",
          this,
          this)
      _results = results
    else _fail("join")
    end

  fun ref _connection(): net.TCPConnection => _socket

  fun ref _on_connection_failure(reason: net.ConnectionFailureReason) =>
    _fail("connect")

  fun ref _on_connected() =>
    if _socket.send(_results) isnt net.SendAccepted then _fail("send") end

  fun ref _on_sent(token: net.SendToken) =>
    _sent = true
    _socket.close()

  fun ref _on_received(data: Array[U8] iso): net.ReadAction =>
    if _ack or (String.from_array(consume data) != "Y") then
      _fail("receipt")
    else _ack = true
    end
    net.KeepReading

  fun ref _on_closed() =>
    if _closed then return end
    if not (_sent and _ack) then
      _fail("receipt")
      return
    end
    try
      let run = _interval as _Interval
      let store = _store as _CheckpointStore
      run.publish(_env, store, _env.args(3)?)?
      _env.out.print("saved " + run.finish.string())
      _closed = true
      store.dispose()
    else _fail("publish")
    end

  fun ref _fail(reason: String) =>
    if _closed then return end
    _closed = true
    _env.err.print("failed " + reason)
    _env.exitcode(2)
    match _child
    | let child: proc.ProcessMonitor => child.dispose()
    end
    match _store
    | let store: _CheckpointStore => store.dispose()
    end
    if _results.size() > 0 then _socket.hard_close() end
