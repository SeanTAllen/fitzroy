use files = "files"
use time = "time"

use @raise[I32](sig: I32) if posix

primitive \nodoc\ _StorageKey
  fun apply(word: String): String => word

primitive \nodoc\ _StorageTestSpec
  fun apply(): _CheckpointSpec ? =>
    let input = TCPSourceConfig[String].u32_be(_Word, "::1", 0)
    let output = TCPSinkConfig[String](_Text, "::1", 1)
    let app =
      Fitzroy.source[String]("Words", input)
        .to[String](_SplitWords, 16)
        .key_by(_StorageKey)
        .to[String, _Counter](
          _WordTag where max_keys = 16, state_codec = _CounterCodec)
        .to_sink(output)
    match app._checkpoint_spec("StorageTest", "1")
    | let spec: _CheckpointSpec => spec
    else error
    end

primitive \nodoc\ _StorageHelper
  fun run(env: Env) =>
    try
      let mode = env.args(2)?
      let dir_name = env.args(3)?
      let path = files.FilePath(files.FileAuth(env.root), dir_name)
      if mode.at("committed-") then
        _TestCommittedHelper(env, path, mode.substring(10))?
        return
      end
      if mode.at("worker-") then
        _TestWorkerHelper.run(env, path, mode.substring(7))?
        return
      end
      if mode.at("receiver-") then
        _LedgerHelper.run(env, path, mode)?
        return
      end
      match mode
      | "seed" => _seed(env, path)?
      | "crash-after-write"
      | "crash-after-sync"
      | "crash-after-rename"
      | "crash-after-publish" =>
        _crash(env, path, mode)?
      | "verify" => _verify(env, path)?
      | "hold-lock" => _LockHolder(env, path)
      | "try-lock" => _try_lock(env, path)
      else
        env.err.print("unknown helper mode: " + mode)
        env.err.flush()
        env.exitcode(2)
      end
    else
      env.err.print("helper failed")
      env.err.flush()
      env.exitcode(2)
    end

  fun _seed(env: Env, path: files.FilePath) ? =>
    let spec = _StorageTestSpec()?
    let store = _open_store(env, path)?
    let driver: _Driver = spec.bind()
    var i: USize = 0
    while i < 100 do
      _drive_one(driver, "w" + (i % 5).string())?
      i = i + 1
    end
    _save_store(env, store, driver, None)?
    store.dispose()
    env.out.print("seeded " + driver.completed().string())
    env.out.flush()

  fun _crash(env: Env, path: files.FilePath, mode: String) ? =>
    let spec = _StorageTestSpec()?
    let store = _open_store(env, path)?
    let driver = _restore_store(env, store, spec)?
    _drive_one(driver, "w0")?
    _save_store(env, store, driver, _CrashStoreOps(mode))?
    store.dispose()
    env.err.print("expected signal did not terminate process")
    env.err.flush()
    env.exitcode(99)

  fun _verify(env: Env, path: files.FilePath) ? =>
    let spec = _StorageTestSpec()?
    let store = _open_store(env, path)?
    let pending_path = files.FilePath.from(path, "pending", path.caps)?
    @pony_os_clear_errno()
    try
      files.FileInfo(pending_path)?
      store.dispose()
      env.err.print("stale pending file remained")
      env.err.flush()
      env.exitcode(3)
      return
    else
      if not _StorageUtil.is_enoent() then
        store.dispose()
        env.err.print("unexpected stat error on pending")
        env.err.flush()
        env.exitcode(3)
        return
      end
    end
    let driver = _restore_store(env, store, spec)?
    let pos = driver.completed()
    let out = _drive_one(driver, "w0")?
    store.dispose()
    env.out.print("restored " + pos.string() + " " + out)
    env.out.flush()

  fun _try_lock(env: Env, path: files.FilePath) =>
    match \exhaustive\ _Storage.open(path)
    | _StoreLocked =>
      env.out.print("locked-by-other")
      env.out.flush()
    | let store: _CheckpointStore =>
      store.dispose()
      env.out.print("acquired")
      env.out.flush()
    | let err: String =>
      env.err.print(err)
      env.err.flush()
      env.exitcode(2)
    end

  fun _open_store(env: Env, path: files.FilePath): _CheckpointStore ? =>
    match \exhaustive\ _Storage.open(path)
    | let store: _CheckpointStore => store
    | _StoreLocked =>
      env.err.print("store locked")
      env.err.flush()
      error
    | let err: String =>
      env.err.print(err)
      env.err.flush()
      error
    end

  fun _save_store(
    env: Env,
    store: _CheckpointStore,
    driver: _Driver,
    ops: (_StoreOps | None))
    ?
  =>
    let snap =
      match \exhaustive\ store.snapshot(driver, 4, 65_536, ops)
      | let s: _StoreSnapshot => s
      | _DriverBusy =>
        env.err.print("snapshot start: driver busy")
        env.err.flush()
        error
      | let err: String =>
        env.err.print("snapshot start: " + err)
        env.err.flush()
        error
      end
    while true do
      match \exhaustive\ snap.step()
      | _StepProgress => None
      | _StepDone => return
      | let err: String =>
        env.err.print("snapshot step: " + err)
        env.err.flush()
        error
      end
    end

  fun _restore_store(
    env: Env,
    store: _CheckpointStore,
    spec: _CheckpointSpec)
    : _Driver ?
  =>
    let rest =
      match \exhaustive\ store.restore(spec, 4, 65_536)
      | let r: _StoreRestore => r
      | _NoCheckpoint =>
        env.err.print("restore start: no checkpoint")
        env.err.flush()
        error
      | let err: String =>
        env.err.print("restore start: " + err)
        env.err.flush()
        error
      end
    while true do
      match \exhaustive\ rest.step()
      | _StepProgress => None
      | let driver: _Driver iso => return consume driver
      | let err: String =>
        env.err.print("restore step: " + err)
        env.err.flush()
        error
      end
    end
    error

  fun _drive_one(driver: _Driver, text: String): String ? =>
    let out = recover trn String end
    var next = driver.start(text.array())
    while true do
      match \exhaustive\ next
      | let _: _Batch => error
      | let chunks: Array[ByteSeq] val =>
        for chunk in chunks.values() do out.append(chunk) end
        if not driver.written() then error end
        if not driver.pending() then break end
        next = driver.resume()
      | None =>
        if not driver.pending() then break end
        next = driver.resume()
      | let _: String => error
      end
    end
    consume out

class \nodoc\ _CrashStoreOps is _StoreOps
  let _mode: String

  new create(mode: String) => _mode = mode

  fun ref after_write(): (String | None) =>
    if _mode == "crash-after-write" then
      ifdef posix then @raise(I32(9)) end
    end
    None

  fun ref after_sync(): (String | None) =>
    if _mode == "crash-after-sync" then
      ifdef posix then @raise(I32(9)) end
    end
    None

  fun ref after_rename(): (String | None) =>
    if _mode == "crash-after-rename" then
      ifdef posix then @raise(I32(9)) end
    end
    None

  fun ref after_publish(): (String | None) =>
    if _mode == "crash-after-publish" then
      ifdef posix then @raise(I32(9)) end
    end
    None

actor \nodoc\ _LockHolder
  let _env: Env
  var _timers: (time.Timers | None) = None
  var _store: (_CheckpointStore | None) = None

  new create(env: Env, path: files.FilePath) =>
    _env = env
    match \exhaustive\ _Storage.open(path)
    | let store: _CheckpointStore =>
      _store = store
      let timers = time.Timers
      timers(time.Timer(_LockWatchdog(this), time.Nanos.from_seconds(15)))
      _timers = timers
      _env.input(_LockInput(this))
      _env.out.print("locked")
      _env.out.flush()
    | _StoreLocked =>
      _env.err.print("store locked")
      _env.err.flush()
      _env.exitcode(2)
    | let err: String =>
      _env.err.print(err)
      _env.err.flush()
      _env.exitcode(2)
    end

  be kill() =>
    ifdef posix then @raise(I32(9)) end

  be release() =>
    match (_timers = None)
    | let timers: time.Timers => timers.dispose()
    end
    match (_store = None)
    | let store: _CheckpointStore => store.dispose()
    end

  be timeout() =>
    _env.exitcode(3)
    _env.input.dispose()
    release()

class \nodoc\ iso _LockInput is InputNotify
  let _holder: _LockHolder
  embed _buf: String ref = String

  new iso create(holder: _LockHolder) => _holder = holder

  fun ref apply(data: Array[U8] iso) =>
    _buf.append(consume data)
    if _buf.contains("kill\n") then _holder.kill() end

  fun ref dispose() =>
    _holder.release()

class \nodoc\ iso _LockWatchdog is time.TimerNotify
  let _holder: _LockHolder

  new iso create(holder: _LockHolder) => _holder = holder

  fun ref apply(timer: time.Timer, count: U64): Bool =>
    _holder.timeout()
    false
