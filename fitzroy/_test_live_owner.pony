use bp = "backpressure"
use buffered = "buffered"
use files = "files"
use net = "net"
use proc = "process"

primitive \nodoc\ _LiveCommand
  fun apply(env: Env) =>
    try
      if env.args.size() != 8 then error end
      let cuts =
        _LiveCuts(
          env.args(5)?.u64()?, env.args(6)?.u64()?, env.args(7)?.u64()?)?
      _LiveOwner(env, cuts, env.args(3)?, env.args(4)?)
    else env.exitcode(2)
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
  var _store: (_RangeStore | None) = None
  var _lock: (_OwnedFD | None) = None
  var _manifest: (_RangeManifest | None) = None
  var _left: (_TestRangeTable | None) = None
  var _right: (_TestRangeTable | None) = None
  var _moving: (_RangeStats | None) = None
  var _interval: (_LiveBatch | None) = None
  var _phase: _HandoverPhase = _LiveReading
  var _session: _Bytes = []
  var _pos: U64 = 0
  var _ending: Bool = false
  var _fresh: Bool = false
  var _started_size: USize = 0

  new create(env: Env, cuts: _LiveCuts, mode: String, port: String) =>
    _env = env
    _cuts = cuts
    _mode = mode
    _port = port
    try
      _session = _CryptoClusterIdGen()?
      let path = files.FilePath(files.FileAuth(env.root), env.args(2)?)
      (let dir, let fd) =
        _StorageUtil.open_directory(path) as (files.Directory, _OwnedFD)
      let store =
        try
          _lock = _FileLocks.open_existing(dir, fd, "ranges.lock") as _OwnedFD
          _RangeStore(dir, fd, cuts, mode)?
        else
          dir.dispose()
          fd.dispose()
          error
        end
      _store = store
      let m = store.images.current()?
      _manifest = m
      _pos = m.pair.pos
      store.sync()?
      _left = _TestRangeTable.load(store.images, m, 0)?
      if (_pos >= cuts.grow) and (_pos < cuts.shrink) then
        _spawn(m)?
      else
        _install_local(m)?
        _ready()?
      end
    else _fail("open")
    end

  fun ref _spawn(m: _RangeManifest) ? =>
    let auth = files.FileAuth(_env.root)
    let path = files.FilePath(auth, _env.args(0)?)
    let sum = _RangeHash(m.encode(_cuts)?)?
    let args: Array[String] val =
      [ path.path; "--range-peer"; _env.args(2)?; _mode
        _ReceiverHex(_session); _ReceiverHex(sum)
        _cuts.grow.string(); _cuts.every.string(); _cuts.shrink.string()
        "--ponymaxthreads=1" ]
    _phase = _LiveLoading
    _peer =
      proc.StartProcess(
        proc.StartProcessAuth(_env.root),
        bp.ApplyReleaseBackpressureAuth(_env.root),
        _LiveResponses(this, _mode == "outside"),
        path,
        args,
        []) as proc.ProcessMonitor

  fun ref _install_local(m: _RangeManifest) ? =>
    let store = _store as _RangeStore
    let b = _TestRangeTable.load(store.images, m, 1)?
    let stats = _RangePacket.of_table(b)
    match _moving
    | let prior: _RangeStats => prior.check(stats)?
    end
    _moving = stats
    _right = b

  fun ref _ready() ? =>
    let store = _store as _RangeStore
    let m = _manifest as _RangeManifest
    let stats = _RangePacket.of_table(_left as _TestRangeTable)
    stats.combined(_moving as _RangeStats, _pos)?
    if m.due(_cuts)? then
      let next = _RangeManifest(m.pair, m.epoch + 1, m.left, m.right)
      store.publish(next, "layout")?
      _manifest = next
      _log("layout " + _pos.string() + " " + next.epoch.string())
    end
    _phase = _LiveReading
    if _listener is None then
      _listener = _LiveListen(_env, this, _cuts, _pos)
    else _resume()?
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
        (target != (_pos +? bodies.size().u64()))
      then
        error
      end
      _ending = ending
      _fresh = bodies.size() > 0
      if not _fresh then
        if not ending then error end
        _resume()?
        return
      end
      let store = _store as _RangeStore
      let a = _left as _TestRangeTable
      let interval =
        _LiveBatch(
          _session,
          store,
          _pos,
          target,
          bodies,
          _RangePacket.of_table(a),
          _moving as _RangeStats,
          _right is None)?
      _interval = interval
      if _right is None then
        _phase = _LiveStarting
        (_peer as proc.ProcessMonitor).write(interval.work)
        if _mode == "dispatch" then _log("dispatch " + target.string()) end
      else
        interval.compute(store.images, a, _right)?
        _capture(interval.output()?)
      end
    else _fail("input")
    end

  be packet(data: _Bytes) =>
    try
      let r: buffered.Reader = buffered.Reader
      r.append(data)
      match _phase
      | _LiveLoading =>
        let m = _manifest as _RangeManifest
        let proof = _Install.proof(_session, m, _cuts)?
        if not _DigestBytes.equal(proof, r.block(proof.size())?) then
          error
        end
        let stats = _RangePacket.read(r)?
        if (r.u32_be()? != 2) or (r.size() != 0) then error end
        match _moving
        | let prior: _RangeStats => prior.check(stats)?
        end
        _moving = stats
        _right = None
        _log("loaded " + _pos.string())
        _ready()?
      | _LiveStarting =>
        let interval = _interval as _LiveBatch
        interval.identity.check(r, 2)?
        if r.size() != 0 then error end
        _started_size = data.size() + 4
        _phase = _LiveComputing
        let store = _store as _RangeStore
        interval.compute(store.images, _left as _TestRangeTable, None)?
      | _LiveComputing =>
        let interval = _interval as _LiveBatch
        interval.accept(r)?
        _log(
          "pipe " + interval.pair.pos.string() + " " +
          interval.work.size().string() + " " + _started_size.string() +
          " " + (data.size() + 4).string())
        _capture(interval.output()?)
      else error
      end
    else _fail("response")
    end

  fun ref _capture(bytes: _Bytes) =>
    _phase = _LiveCapture(this, net.TCPConnectAuth(_env.root), _port, bytes)

  be confirm(capture: _LiveCapture) =>
    try
      if _phase isnt capture then error end
      let store = _store as _RangeStore
      let batch' = _interval as _LiveBatch
      let epoch = (_manifest as _RangeManifest).epoch
      let m =
        _RangeManifest(
          batch'.pair, epoch, batch'.left_digest, batch'.right_digest)
      store.publish(m, "data")?
      _manifest = m
      _moving = batch'.right
      _pos = m.pair.pos
      _interval = None
      _log("saved " + _pos.string())
      if _pos == _cuts.grow then
        _spawn(m)?
      elseif _pos == _cuts.shrink then
        _install_local(m)?
        _retire()?
      else _resume()?
      end
    else _fail("publish")
    end

  fun ref _retire() ? =>
    _phase = _LiveExiting
    (_peer as proc.ProcessMonitor).done_writing()

  be exited(clean: Bool) =>
    _peer = None
    try
      if (_phase isnt _LiveExiting) or (not clean) then error end
      _log("retired " + _pos.string())
      _ready()?
    else _fail("peer")
    end

  fun ref _resume() ? =>
    if _ending and (_peer isnt None) then
      _retire()?
      return
    end
    _phase = if _ending then _LiveEnding else _LiveReading end
    (_stream as _LiveStream).saved(_pos, _fresh)

  fun ref _dispose() =>
    match _store
    | let store: _RangeStore =>
      _log("reads " + store.images.reads.string())
      store.fd.dispose()
      store.dir.dispose()
    end
    _store = None
    match _lock
    | let lock: _OwnedFD => lock.dispose()
    end
    _lock = None

  be failed(reason: String) => _fail(reason)

  be closed(clean: Bool) =>
    if clean and (_phase is _LiveEnding) then
      _phase = _LiveDone
      _dispose()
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
    _dispose()
