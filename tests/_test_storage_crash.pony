use bp = "backpressure"
use files = "files"
use proc = "process"
use pt = "pony_test"
use time = "time"

class \nodoc\ iso _TestStorageCrash is pt.UnitTest
  let _mode: String
  let _expected: String

  new iso create(mode: String, expected: String) =>
    _mode = mode
    _expected = expected

  fun name(): String => "integration/storage/" + _mode

  fun apply(h: pt.TestHelper) ? =>
    let auth = files.FileAuth(h.env.root)
    let helper = files.FilePath(auth, h.env.args(0)?)
    let prefix =
      ifdef posix then "/tmp/fitzroy-crash-" else "fitzroy-crash-" end
    let dir = files.FilePath.mkdtemp(auth, prefix)?
    h.long_test(time.Nanos.from_seconds(25))
    let runner = _CrashSequence(h, helper, dir, _mode, _expected)
    h.dispose_when_done(runner)

class \nodoc\ iso _TestStorageConcurrentLock is pt.UnitTest
  fun name(): String => "integration/storage/concurrent-lock"

  fun apply(h: pt.TestHelper) ? =>
    let auth = files.FileAuth(h.env.root)
    let helper = files.FilePath(auth, h.env.args(0)?)
    let prefix = ifdef posix then "/tmp/fitzroy-lock-" else "fitzroy-lock-" end
    let dir = files.FilePath.mkdtemp(auth, prefix)?
    h.long_test(time.Nanos.from_seconds(25))
    let runner = _ConcurrentLockSequence(h, helper, dir)
    h.dispose_when_done(runner)

primitive \nodoc\ _StorageProc
  fun start(
    env: Env,
    helper: files.FilePath,
    mode: String,
    dir: files.FilePath,
    notify: proc.ProcessNotify iso)
    : (proc.ProcessMonitor | proc.ProcessError)
  =>
    let args: Array[String] val =
      [ helper.path
        "--fitzroy-storage-helper"
        mode
        dir.path
        "--ponymaxthreads=1" ]
    proc.StartProcess(
      proc.StartProcessAuth(env.root),
      bp.ApplyReleaseBackpressureAuth(env.root),
      consume notify,
      helper,
      args,
      [])

class \nodoc\ iso _StepCapture is proc.ProcessNotify
  let _sink: _StepSink
  let _tag: String
  let _ready_line: (String | None)
  embed _out: _Transcript = _Transcript
  embed _err: _Transcript = _Transcript
  embed _completion: _Completion = _Completion
  var _notified_ready: Bool = false

  new iso create(
    sink: _StepSink,
    tag_name: String,
    ready_line: (String | None) = None)
  =>
    _sink = sink
    _tag = tag_name
    _ready_line = ready_line

  fun ref stdout(process: proc.ProcessMonitor ref, data: Array[U8] iso) =>
    _out.append(consume data)
    match _ready_line
    | let expected: String =>
      if (not _notified_ready) and _out.starts_with(expected) then
        _notified_ready = true
        _sink.step_ready(_tag, expected)
      end
    end

  fun ref stderr(process: proc.ProcessMonitor ref, data: Array[U8] iso) =>
    _err.append(consume data)

  fun ref failed(process: proc.ProcessMonitor ref, err: proc.ProcessError) =>
    match _completion.failed(err)
    | let terminal: proc.ProcessError =>
      _sink.step_done(
        _tag,
        terminal,
        _out.string(),
        _err.string(),
        _out.overflow() or _err.overflow())
    end

  fun ref dispose(
    process: proc.ProcessMonitor ref,
    status: proc.ProcessExitStatus)
  =>
    _sink.step_done(
      _tag,
      _completion.exited(status),
      _out.string(),
      _err.string(),
      _out.overflow() or _err.overflow())

primitive \nodoc\ _ExpectExit
  fun apply(
    h: pt.TestHelper,
    tag_name: String,
    status: _Status,
    out: String,
    err: String,
    overflow: Bool,
    expected_out: String)
    : Bool
  =>
    match status
    | let ex: proc.Exited =>
      if ex.exit_code() != 0 then
        h.fail(
          tag_name + " exited " + ex.exit_code().string() +
            " stdout=" + out + " stderr=" + err)
        return false
      end
    else
      h.fail(tag_name + " failed: " + status.string() + " stderr=" + err)
      return false
    end
    if overflow then
      h.fail(tag_name + " transcript overflowed")
      return false
    end
    if out != expected_out then
      h.fail(
        tag_name + " expected stdout '" + expected_out + "', got '" +
          out + "' stderr=" + err)
      return false
    end
    if err != "" then
      h.fail(tag_name + " unexpected stderr: " + err)
      return false
    end
    true

  fun killed(
    h: pt.TestHelper,
    tag_name: String,
    status: _Status,
    out: String,
    err: String,
    overflow: Bool,
    expected_out: String)
    : Bool
  =>
    match status
    | let sig: proc.Signaled =>
      if sig.signal() != 9 then
        h.fail(
          tag_name + " expected SIGKILL (9), got " + sig.signal().string())
        return false
      end
    else
      h.fail(
        tag_name + " expected SIGKILL (9), got " + status.string() +
          " stderr: " + err)
      return false
    end
    if overflow then
      h.fail(tag_name + " transcript overflowed")
      return false
    end
    if out != expected_out then
      h.fail(
        tag_name + " expected stdout '" + expected_out + "', got '" +
          out + "' stderr=" + err)
      return false
    end
    if err != "" then
      h.fail(tag_name + " unexpected stderr: " + err)
      return false
    end
    true

actor \nodoc\ _CrashSequence is _StepSink
  let _h: pt.TestHelper
  let _helper: files.FilePath
  let _dir: files.FilePath
  let _mode: String
  let _expected: String
  var _child: (proc.ProcessMonitor | None) = None
  var _done: Bool = false
  var _disposing: Bool = false
  var _cleaned: Bool = false

  new create(
    h: pt.TestHelper,
    helper: files.FilePath,
    dir: files.FilePath,
    mode: String,
    expected: String)
  =>
    _h = h
    _helper = helper
    _dir = dir
    _mode = mode
    _expected = expected
    if _mode.at("receiver-") or _mode.at("worker-") then
      try
        if not files.FilePath.from(_dir, "data", _dir.caps)?.mkdir() then
          error
        end
        let phase =
          if _mode.at("worker-recover-") then "recover"
          elseif _mode.at("worker-publish-") then "publish"
          elseif _mode.at("worker-live-") then "live-publication"
          elseif _mode.at("worker-epoch-") then "epoch"
          elseif _mode.at("worker-pair-") then "pair"
          elseif _mode.at("worker-") then "worker"
          elseif _mode.at("receiver-writer-") then "writer"
          elseif _mode.at("receiver-live-") then "live"
          elseif _mode.at("receiver-resolve-") then "resolve"
          else "init"
          end
        if _mode.at("worker-live-recover-") then
          _launch("before-recovery", "worker-live-" + _first_crash())
        else
          _launch(phase, _mode)
        end
      else
        _h.fail("failed to create storage directory")
        _finish(false)
      end
    else
      _launch("seed", "seed")
    end

  fun ref _launch(step_tag: String, mode: String) =>
    match \exhaustive\
      _StorageProc.start(
        _h.env, _helper, mode, _dir, _StepCapture(this, step_tag))
    | let child: proc.ProcessMonitor => _child = child
    | let err: proc.ProcessError =>
      _h.fail(step_tag + " launch failed: " + err.string())
      _finish(false)
    end

  be step_ready(tag_name: String, line: String) => None

  be step_done(
    tag_name: String,
    status: _Status,
    out: String,
    err: String,
    overflow: Bool)
  =>
    _child = None
    if _disposing then
      _dir.remove()
      return
    end
    if _done then return end
    match tag_name
    | "publish" =>
      let cut: String = _mode.substring(7)
      if not _ExpectExit.killed(_h, cut, status, out, err, overflow, "") then
        _finish(false)
        return
      end
      if not _witness(cut) then return end
      _launch("verify", "worker-publish-check-" + _mode.substring(15))
    | "recover" | "repeat-recovery" =>
      let point: String = _mode.substring(15)
      let cut: String =
        if tag_name == "repeat-recovery" then "recover-sync"
        elseif (point == "rename") or (point == "publish") then
          "reserve-" + point
        else "recover-" + point
        end
      if not _ExpectExit.killed(_h, cut, status, out, err, overflow, "") then
        _finish(false)
        return
      end
      if not _witness(cut) then return end
      if cut == "recover-clean" then
        _launch("repeat-recovery", "worker-recover-repeat")
      else
        _launch("verify", "worker-recover-check-" + point)
      end
    | "before-recovery" | "live-publication" =>
      let cut: String =
        if tag_name == "before-recovery" then _first_crash()
        else _mode.substring(12)
        end
      if not _ExpectExit.killed(_h, cut, status, out, err, overflow, "") then
        _finish(false)
        return
      end
      if not _witness(cut) then return end
      if tag_name == "before-recovery" then
        _launch("live-publication", _mode)
      else
        _launch("verify", "worker-live-check-" + cut)
      end
    | "epoch" | "epoch-retry" =>
      let point: String = _mode.substring(13)
      let cut = if tag_name == "epoch" then point else "reserve-publish" end
      if not _ExpectExit.killed(_h, cut, status, out, err, overflow, "") then
        _finish(false)
        return
      end
      if not _witness(cut) then return end
      if cut == "reserve-rename" then
        _launch("epoch-retry", "worker-epoch-repeat")
      else
        _launch("verify", "worker-epoch-check-" + point)
      end
    | "pair" | "pair-retry" =>
      let prefix: String = _mode.substring(0, 14)
      let cut =
        if tag_name == "pair" then _mode.substring(14) else "remove" end
      if not _ExpectExit.killed(_h, cut, status, out, err, overflow, "") then
        _finish(false)
        return
      end
      if not _witness(cut) then return end
      if cut == "init-rename" then
        _launch("pair-retry", prefix + "retry")
      else
        _launch("verify", prefix + "check-" + cut)
      end
    | "worker" | "repeat-init" | "repeat-reserve" =>
      let cut: String =
        match tag_name
        | "repeat-init" => "remove"
        | "repeat-reserve" => "reserve-publish"
        else _mode.substring(7)
        end
      if not _ExpectExit.killed(_h, cut, status, out, err, overflow, "") then
        _finish(false)
        return
      end
      if not _witness(cut) then return end
      match cut
      | "init-rename" => _launch("repeat-init", "worker-repeat-init")
      | "reserve-rename" => _launch("repeat-reserve", "worker-repeat-reserve")
      else
        let check =
          if tag_name == "repeat-reserve" then "reserve-twice"
          else cut
          end
        _launch("verify", "worker-check-" + check)
      end
    | "live" | "resolve" | "repeat" =>
      let live = tag_name == "live"
      let point: String = _mode.substring(if live then 14 else 17 end)
      let target =
        if tag_name == "repeat" then
          if point == "promote" then "head-rename" else "reclaim-aborted" end
        elseif point.at("bind-") then "fence-" + point.substring(5)
        else point
        end
      if not _ExpectExit.killed(_h, target, status, out, err, overflow, "") then
        _finish(false)
        return
      end
      if not _witness(target) then return end
      if live then
        _launch("verify", "receiver-live-check-" + point)
      elseif (tag_name == "resolve") and
        ((point == "promote") or (point == "abort-rename"))
      then
        _launch("repeat", "receiver-repeat-" + point)
      else
        _launch("verify", "receiver-confirmed-" + point)
      end
    | "writer" =>
      let point: String = _mode.substring(16)
      if not _ExpectExit.killed(_h, point, status, out, err, overflow, "") then
        _finish(false)
        return
      end
      if not _writer_files("SIGKILL") then
        _finish(false)
        return
      end
      _launch("verify", "receiver-reopen-" + point)
    | "init" | "retry" =>
      let point =
        if tag_name == "init" then _mode.substring(9) else "remove" end
      if not _ExpectExit.killed(_h, point, status, out, err, overflow, "") then
        _finish(false)
        return
      end
      try
        _InitRemnants(_dir, point)?
      else
        _h.fail("unexpected files after SIGKILL at " + point)
        _finish(false)
        return
      end
      if point == "rename" then
        _launch("retry", "receiver-retry")
      else
        _launch("verify", "receiver-verify")
      end
    | "seed" =>
      if not _ExpectExit(
        _h, tag_name, status, out, err, overflow, "seeded 100\n")
      then
        _finish(false)
        return
      end
      _launch("crash", _mode)
    | "crash" =>
      if not _ExpectExit.killed(
        _h, _mode, status, out, err, overflow, "")
      then
        _finish(false)
        return
      end
      let expect_pending =
        (_mode == "crash-after-write") or (_mode == "crash-after-sync")
      let pending =
        try
          files.FilePath.from(_dir, "pending", _dir.caps)?
        else
          _h.fail(_mode + " failed to build pending path")
          _finish(false)
          return
        end
      if pending.exists() != expect_pending then
        _h.fail(_mode + " unexpected pending state after SIGKILL")
        _finish(false)
        return
      end
      if expect_pending then
        let size =
          try files.FileInfo(pending)?.size
          else
            _h.fail(_mode + " failed to stat pending after SIGKILL")
            _finish(false)
            return
          end
        if size == 0 then
          _h.fail(_mode + " pending file empty after write")
          _finish(false)
          return
        end
      end
      _launch("verify", "verify")
    | "verify" =>
      let ok = _ExpectExit(_h, tag_name, status, out, err, overflow, _expected)
      _finish(ok and ((not _mode.at("receiver-writer-")) or
        _writer_files("restart")))
    end

  fun _first_crash(): String =>
    if _mode.at("worker-live-recover-discard") then "prepare-confirm"
    else "decide-confirm"
    end

  fun ref _witness(point: String): Bool =>
    try
      let mark = files.FilePath.from(_dir, "at-" + point, _dir.caps)?
      if not files.FileInfo(mark)?.directory then error end
      true
    else
      _h.fail("missing crash witness at " + point)
      _finish(false)
      false
    end

  fun _writer_files(stage: String): Bool =>
    let point: String = _mode.substring(16)
    try
      _WriterRemnants(_dir, point, _expected.trim(0, _expected.size() - 1))?
      true
    else
      _h.fail("unexpected writer files after " + stage + " at " + point)
      false
    end

  fun ref _finish(ok: Bool) =>
    if _done then return end
    _done = true
    var final_ok = ok
    if _child is None then
      _cleaned = true
      if not _dir.remove() then
        _h.fail("failed to remove temp directory " + _dir.path)
        final_ok = false
      end
    end
    _h.complete(final_ok)

  be dispose() =>
    _disposing = true
    match \exhaustive\ _child
    | let child: proc.ProcessMonitor => child.dispose()
    | None => if not _cleaned then _cleaned = true; _dir.remove() end
    end

actor \nodoc\ _ConcurrentLockSequence is _StepSink
  let _h: pt.TestHelper
  let _helper: files.FilePath
  let _dir: files.FilePath
  var _holder: (proc.ProcessMonitor | None) = None
  var _other: (proc.ProcessMonitor | None) = None
  var _try_lock_done: Bool = false
  var _done: Bool = false
  var _disposing: Bool = false
  var _cleaned: Bool = false

  new create(h: pt.TestHelper, helper: files.FilePath, dir: files.FilePath) =>
    _h = h
    _helper = helper
    _dir = dir
    _launch_other("seed", "seed")

  fun ref _launch_other(step_tag: String, mode: String) =>
    match \exhaustive\
      _StorageProc.start(
        _h.env, _helper, mode, _dir, _StepCapture(this, step_tag))
    | let child: proc.ProcessMonitor => _other = child
    | let err: proc.ProcessError =>
      _h.fail(step_tag + " launch failed: " + err.string())
      _finish(false)
    end

  fun ref _launch_holder() =>
    match \exhaustive\
      _StorageProc.start(
        _h.env,
        _helper,
        "hold-lock",
        _dir,
        _StepCapture(this, "holder", "locked\n"))
    | let child: proc.ProcessMonitor => _holder = child
    | let err: proc.ProcessError =>
      _h.fail("holder launch failed: " + err.string())
      _finish(false)
    end

  be step_ready(tag_name: String, line: String) =>
    if _done or _disposing then return end
    if tag_name == "holder" then
      _launch_other("try-lock", "try-lock")
    end

  be step_done(
    tag_name: String,
    status: _Status,
    out: String,
    err: String,
    overflow: Bool)
  =>
    if tag_name == "holder" then _holder = None else _other = None end
    if _disposing then
      if (_holder is None) and (_other is None) then _dir.remove() end
      return
    end
    if _done then return end
    match tag_name
    | "seed" =>
      if not _ExpectExit(
        _h, tag_name, status, out, err, overflow, "seeded 100\n")
      then
        _finish(false)
        return
      end
      _launch_holder()
    | "try-lock" =>
      if not _ExpectExit(
        _h, tag_name, status, out, err, overflow, "locked-by-other\n")
      then
        _finish(false)
        return
      end
      _try_lock_done = true
      match _holder
      | let holder: proc.ProcessMonitor =>
        holder.write("kill\n")
        holder.done_writing()
      else
        _h.fail("holder disappeared before kill")
        _finish(false)
      end
    | "holder" =>
      if not _try_lock_done then
        _h.fail("holder exited before try-lock completed")
        _finish(false)
        return
      end
      if not _ExpectExit.killed(
        _h, "holder", status, out, err, overflow, "locked\n")
      then
        _finish(false)
        return
      end
      _launch_other("verify", "verify")
    | "verify" =>
      _finish(
        _ExpectExit(
          _h, tag_name, status, out, err, overflow, "restored 100 w0=21\n"))
    end

  fun ref _finish(ok: Bool) =>
    if _done then return end
    _done = true
    var final_ok = ok
    if (_holder is None) and (_other is None) then
      _cleaned = true
      if not _dir.remove() then
        _h.fail("failed to remove temp directory " + _dir.path)
        final_ok = false
      end
    end
    _h.complete(final_ok)

  be dispose() =>
    _disposing = true
    var active = false
    match _holder
    | let holder: proc.ProcessMonitor =>
      active = true
      holder.dispose()
    end
    match _other
    | let other: proc.ProcessMonitor =>
      active = true
      other.dispose()
    end
    if (not active) and (not _cleaned) then
      _cleaned = true
      _dir.remove()
    end

primitive \nodoc\ _InitRemnants
  fun apply(root: files.FilePath, point: String) ? =>
    let mark = files.FilePath.from(root, "at-" + point, root.caps)?
    if not files.FileInfo(mark)?.directory then error end
    let path = files.FilePath.from(root, "data", root.caps)?
    let d = files.Directory(path)?
    try
      let expected: Array[String] val =
        match point
        | "marker" => ["receiver.init"]
        | "lock" => ["receiver.init"; "receiver.lock"]
        | "create" | "write" | "sync" | "close" =>
          ["receiver.init"; "receiver.lock"; "receiver.tmp"]
        | "rename" | "publish" =>
          ["receiver.init"; "receiver.lock"; "receiver"]
        | "remove" | "confirm" => ["receiver.lock"; "receiver"]
        else error
        end
      if d.entries()?.size() != expected.size() then error end
      for name in expected.values() do
        let info = d.infoat(name)?
        if (not info.file) or info.symlink then error end
        let size: USize =
          if (name == "receiver") or
            ((name == "receiver.tmp") and (point != "create"))
          then 54
          else 0
          end
        if info.size != size then error end
      end
    else error
    then
      d.dispose()
    end

primitive \nodoc\ _WriterRemnants
  fun apply(root: files.FilePath, point: String, pending: String) ? =>
    let mark = files.FilePath.from(root, "at-" + point, root.caps)?
    if not files.FileInfo(mark)?.directory then error end
    let path = files.FilePath.from(root, "data", root.caps)?
    let d = files.Directory(path)?
    try
      if d.entries()?.size() != 4 then error end
      for name in
        ["receiver"; "receiver.lock"; "committed.1"; pending].values()
      do
        let info = d.infoat(name)?
        if (not info.file) or info.symlink then error end
        if (name == "receiver.lock") != (info.size == 0) then error end
      end
    else error
    then
      d.dispose()
    end
