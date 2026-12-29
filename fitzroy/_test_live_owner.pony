use bp = "backpressure"
use buffered = "buffered"
use files = "files"
use net = "net"
use proc = "process"

primitive \nodoc\ _LiveCommand
  fun apply(env: Env) =>
    try
      if (env.args.size() == 4) and (env.args(2)? == "peer") then
        _LiveCompute(env, env.args(3)?)
      else
        let cuts =
          _LiveCuts(
            env.args(5)?.u64()?, env.args(6)?.u64()?, env.args(7)?.u64()?)?
        _LiveOwner(env, cuts, env.args(3)?, env.args(4)?)
      end
    else env.exitcode(2)
    end

  fun restore(store: _CheckpointStore): _Driver ? =>
    let spec = _TransferBatch.spec()?
    match store.restore(spec)
    | _NoCheckpoint => spec.bind()
    | let op: _StoreRestore =>
      while true do
        match op.step()
        | _StepProgress => None
        | let driver: _Driver iso => return consume driver
        else error
        end
      end
      error
    else error
    end

primitive \nodoc\ _LiveReading
primitive \nodoc\ _LiveLoading
primitive \nodoc\ _LiveStarting
primitive \nodoc\ _LiveComputing
primitive \nodoc\ _LiveExiting
primitive \nodoc\ _LiveEnding
primitive \nodoc\ _LiveDone

type _HandoverPhase is
  ( _LiveReading | _LiveLoading | _LiveStarting | _LiveComputing
  | _LiveCapture | _LiveExiting | _LiveEnding | _LiveDone )

actor \nodoc\ _LiveOwner
  let _env: Env
  let _cuts: _LiveCuts
  let _mode: String
  let _port: String
  var _listener: (_LiveListen | None) = None
  var _stream: (_LiveStream | None) = None
  var _peer: (proc.ProcessMonitor | None) = None
  var _store: (_CheckpointStore | None) = None
  var _driver: (_Driver | None) = None
  var _owners: (_SplitOwners | None) = None
  var _interval: (_Interval | None) = None
  var _phase: _HandoverPhase = _LiveReading
  var _pos: U64 = 0
  var _target: U64 = 0
  var _ending: Bool = false
  var _fresh: Bool = false

  new create(env: Env, cuts: _LiveCuts, mode: String, port: String) =>
    _env = env
    _cuts = cuts
    _mode = mode
    _port = port
    try
      let auth = files.FileAuth(env.root)
      let path = files.FilePath(auth, env.args(0)?)
      let args: Array[String] val =
        [path.path; "--live-handover"; "peer"; mode; "--ponymaxthreads=1"]
      _peer =
        proc.StartProcess(
          proc.StartProcessAuth(env.root),
          bp.ApplyReleaseBackpressureAuth(env.root),
          _LiveResponses(this),
          path,
          args,
          []) as proc.ProcessMonitor
      let dir = files.FilePath(auth, env.args(2)?)
      let store = _StorageHelper._open_store(env, dir)?
      _store = store
      let driver = _LiveCommand.restore(store)?
      _driver = driver
      _pos = driver.completed()
      if (_pos >= cuts.grow) or (driver._slot_size(0)? > 4096) then error end
      _listener = _LiveListen(env, this, cuts, _pos)
    else _fail("open")
    end

  be attach(stream: _LiveStream) =>
    if _phase is _LiveDone then stream.abort() else _stream = stream end

  be batch(
    stream: _LiveStream,
    target: U64,
    bodies: Array[_Bytes] val,
    ending: Bool)
  =>
    try
      if (_phase isnt _LiveReading) or (stream isnt _stream) or
        (target != (_pos +? bodies.size().u64())) or
        (target > _cuts.next(_pos))
      then
        error
      end
      _target = target
      _ending = ending
      _fresh = bodies.size() > 0
      if not _fresh then
        if not ending then error end
        _after()?
        return
      end
      match _owners
      | let owners: _SplitOwners =>
        let interval = _Interval.live(owners, _pos, bodies)?
        _interval = interval
        _phase = _LiveStarting
        (_peer as proc.ProcessMonitor).write(interval.work)
      else
        let driver = _driver as _Driver
        let output = recover trn String end
        for body in bodies.values() do
          output.append(_StorageHelper._drive_one(driver, String.from_array(body))?)
          if driver._slot_size(0)? > 4096 then error end
        end
        if driver.completed() != target then error end
        let results: String val = consume output
        _capture(results.array())
      end
    else _fail("input")
    end

  be packet(data: _Bytes) =>
    try
      let r: buffered.Reader = buffered.Reader
      r.append(data)
      match _phase
      | _LiveLoading =>
        let owners = _owners as _SplitOwners
        if (r.u64_be()? != _pos) or (r.u32_be()?.usize() != owners.loaded) or
          (r.size() != 0)
        then
          error
        end
        _log("loaded " + owners.loaded.string())
        _resume()?
      | _LiveStarting =>
        let interval = _interval as _Interval
        if (r.u64_be()? != _pos) or (r.u64_be()? != _target) or
          (r.size() != 0)
        then
          error
        end
        _phase = _LiveComputing
        interval.local_work()?
      | _LiveComputing =>
        let interval = _interval as _Interval
        let output = interval.join(data)?
        interval.report(_env, true)
        _driver = interval.merged()
        _capture(output)
      else error
      end
    else _fail("response")
    end

  fun ref _capture(bytes: _Bytes) =>
    _phase = _LiveCapture(this, net.TCPConnectAuth(_env.root), _port, bytes)

  be confirm(capture: _LiveCapture) =>
    try
      if _phase isnt capture then error end
      let store = _store as _CheckpointStore
      let driver = _driver as _Driver
      if driver.completed() != _target then error end
      _StorageHelper._save_store(_env, store, driver, None)?
      _pos = _target
      _log("saved " + _pos.string())
      if (_mode == "kill-published") and (_pos == 7) then
        ifdef posix then @raise(I32(9)) end
      end
      _interval = None
      _after()?
    else _fail("publish")
    end

  fun ref _after() ? =>
    if (_ending or (_pos == _cuts.shrink)) and (_peer isnt None) then
      _phase = _LiveExiting
      (_peer as proc.ProcessMonitor).done_writing()
    elseif (_pos == _cuts.grow) and (_owners is None) then
      let owners = _SplitOwners(_driver as _Driver, _pos, 0, true)?
      _owners = owners
      _phase = _LiveLoading
      (_peer as proc.ProcessMonitor).write(owners.load)
    else _resume()?
    end

  be exited(clean: Bool) =>
    _peer = None
    try
      if (_phase isnt _LiveExiting) or (not clean) then error end
      _owners = None
      _log("retired " + _pos.string())
      if (_mode == "kill-shrink") and (_pos == _cuts.shrink) then
        ifdef posix then @raise(I32(9)) end
      end
      _resume()?
    else _fail("peer")
    end

  fun ref _resume() ? =>
    _phase = if _ending then _LiveEnding else _LiveReading end
    (_stream as _LiveStream).saved(_pos, _fresh)

  be failed(reason: String) => _fail(reason)

  be closed(clean: Bool) =>
    if clean and (_phase is _LiveEnding) then
      _phase = _LiveDone
      match _store
      | let store: _CheckpointStore => store.dispose()
      end
      _log("complete " + _pos.string())
    else _fail("close")
    end

  fun _log(msg: String) =>
    _env.out.print(msg)
    _env.out.flush()

  fun ref _fail(reason: String) =>
    if _phase is _LiveDone then return end
    match _phase
    | let capture: _LiveCapture => capture.abort()
    end
    _phase = _LiveDone
    _env.err.print("failed " + reason)
    _env.exitcode(2)
    match _peer
    | let peer: proc.ProcessMonitor => peer.dispose()
    end
    match _listener
    | let listener: _LiveListen => listener.stop()
    end
    match _stream
    | let stream: _LiveStream => stream.abort()
    end
    match _store
    | let store: _CheckpointStore => store.dispose()
    end
