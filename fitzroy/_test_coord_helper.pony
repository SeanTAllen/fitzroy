use files = "files"

primitive \nodoc\ _CoordHelper
  fun run(env: Env) =>
    try
      let args = env.args
      if args(2)? != "run" then error end
      let dir = files.FilePath(files.FileAuth(env.root), args(3)?)
      let port = args(5)?.u16()?
      let peer =
        match args(4)?
        | "listen" => MakePeerConfig.listen(port)
        | "connect" => MakePeerConfig.connect(port) as PeerConfig
        else error
        end
      let sink = args(6)?.u16()?
      let every = args(7)?.u64()?
      let cut = args(8)?.usize()?
      let point = args(9)?
      let occurrence = args(10)?.usize()?
      let app = _CoordApp.two_keyed("ledger", sink)
      let cfg = MakeCheckpointConfig(dir, "rev/1", every) as CheckpointConfig
      if point == "status" then
        _CoordinatedLaunch(env, "Pair", app, cfg, peer, cut where status = 0)
        return
      end
      let hooks = recover iso _CrashHooks(dir, point, occurrence)? end
      _CoordinatedLaunch(env, "Pair", app, cfg, peer, cut, consume hooks)
    else
      env.err.print("invalid coordinated worker arguments")
      env.exitcode(2)
    end

class \nodoc\ _CrashHooks is _CoordStoreHooks
  let _dir: files.FilePath
  let _point: String
  let _occurrence: USize
  var _calls: USize = 0

  new create(dir: files.FilePath, point: String, occurrence: USize) ? =>
    match point
    | "none" | "epoch" | "write" | "sync" | "rename" | "publish"
    | "commit" | "ack" | "before-roll" | "after-roll" | "discard" => None
    else error
    end
    if occurrence == 0 then error end
    _dir = dir
    _point = point
    _occurrence = occurrence

  // A signal alone cannot tell the parent where the child stopped.
  fun _mark(name: String) =>
    try
      let path = files.FilePath.from(_dir, name, _dir.caps)?
      if path.exists() or (not path.mkdir()) then error end
    else
      ifdef posix then @raise(I32(15)) end
    end

  fun ref _hit(name: String): None =>
    if name != _point then return end
    _calls = _calls + 1
    if _calls == _occurrence then
      _mark(name + "-" + _calls.string())
      ifdef posix then @raise(I32(9)) end
    end

  fun ref before_sink() => _mark("opening-sink")
  fun ref before_ack() => _hit("ack")
  fun ref after_write(): (String | None) => _hit("write")
  fun ref after_sync(): (String | None) => _hit("sync")
  fun ref after_rename(): (String | None) => _hit("rename")
  fun ref after_publish(): (String | None) => _hit("publish")
  fun ref after_epoch_write(): (String | None) => _hit("epoch")
  fun ref before_rollforward_rename(): (String | None) => _hit("before-roll")
  fun ref after_rollforward_rename(): (String | None) => _hit("after-roll")
  fun ref after_commit_rename(): (String | None) => _hit("commit")
  fun ref after_discard_prepared(): (String | None) => _hit("discard")

// Opening a store removes pending files. Inspect the bytes before a restart.
primitive \nodoc\ _CoordInspect
  fun spec(cut: USize, listener: Bool): _CoordinatedSpec ? =>
    let role = if listener then _CoordListenerRole else _CoordConnectorRole end
    let app = _CoordApp.two_keyed("ledger")
    let s =
      app._coordinated_spec("Pair", "rev/1", role, cut) as _CoordinatedSpec
    let expected: Array[USize] val =
      match (cut, listener)
      | (0, true) | (6, false) | (7, false) => [10; 20]
      | (3, true) => [20]
      | (3, false) => [10]
      | (0, false) | (6, true) | (7, true) => []
      else error
      end
    if (s.cut_index != cut) or (s.limits.size() != expected.size()) then
      error
    end
    for i in expected.keys() do
      if s.limits(i)? != expected(i)? then error end
    end
    s

  fun image(s: _CoordinatedSpec, bytes: _Bytes)
    : ((U64, U64, U64), String, String) ?
  =>
    let reader =
      _Image.reader_v2(_ReadImage(bytes), s.description, s.limits, s.role)
        as _ImageReader
    for limit in s.limits.values() do
      let size = reader.section() as U64
      // The two tables have distinct limits. The first has one input key.
      // The second has one repeated key and a new suffix for each frame.
      let count = if limit == 10 then U64(1) else reader.position() +? 1 end
      if size != count then error end
      var i: U64 = 0
      while i < size do
        (_, _, let problem) = reader.entry()
        if problem isnt None then error end
        i = i + 1
      end
    end
    if reader.finish() isnt None then error end
    let meta = reader.meta() as _ImageMeta
    ( (meta.cp_id, meta.position, meta.commit_epoch),
      String.from_array(reader.digest() as _Bytes),
      String.from_array(meta.peer_digest) )
