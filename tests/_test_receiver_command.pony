use bp = "backpressure"
use files = "files"
use proc = "process"
use pt = "pony_test"
use time = "time"

class \nodoc\ iso _TestReceiverCommand is pt.UnitTest
  let _mode: String

  new iso create(mode: String) => _mode = mode

  fun name(): String => "integration/receiver/command/" + _mode

  fun apply(h: pt.TestHelper) ? =>
    let plan = _CommandScript(_mode)?
    let auth = files.FileAuth(h.env.root)
    let helper = files.FilePath(auth, h.env.args(0)?)
    let bin = files.Path.join(files.Path.dir(helper.path), "receiver")
    let root = files.FilePath.mkdtemp(auth, "/tmp/fitz-command-")?
    h.long_test(time.Nanos.from_seconds(45))
    h.dispose_when_done(
      _CommandRun(h, plan, helper, files.FilePath(auth, bin), root))

actor \nodoc\ _CommandRun is (_Observer & _StepSink)
  let _h: pt.TestHelper
  let _plan: Array[String] val
  let _helper: files.FilePath
  let _cli: files.FilePath
  let _root: files.FilePath
  let _dir: files.FilePath
  let _other: files.FilePath
  let _timers: time.Timers = time.Timers
  var _pair: _ReceiverPair = _ReceiverPair("init")
  var _step: String = ""
  var _index: USize = 0
  var _key: String = _CommandScript.fixed()
  var _second: String = ""
  var _port: U16 = 0
  var _done: Bool = false

  new create(
    h: pt.TestHelper,
    plan: Array[String] val,
    helper: files.FilePath,
    cli: files.FilePath,
    root: files.FilePath)
  =>
    _h = h
    _plan = plan
    _helper = helper
    _cli = cli
    _root = root
    let auth = files.FileAuth(h.env.root)
    _dir = files.FilePath(auth, files.Path.join(root.path, "data"))
    _other = files.FilePath(auth, files.Path.join(root.path, "other"))
    _timers(time.Timer(_PairAlarm(this), time.Nanos.from_seconds(35)))
    _advance()

  fun ref _advance() =>
    if _pair.problem isnt None then
      _settle()
      return
    end
    if _index == _plan.size() then
      if _pair.active() then _pair.fail("unfinished script") end
      _settle()
      return
    end
    try
      _step = _plan(_index)?
      _index = _index + 1
      _launch()?
    else _fail("launch failed")
    end

  fun ref _launch() ? =>
    let path = _dir.path
    match _step
    | "kill" =>
      if not _dir.mkdir() then error end
      _helper_run("receiver-rename")
    | "peer" =>
      if (_port == 0) or (_pair.server is None) then error end
      _helper_run("receiver-peer-" + _pair.mode + "-" + _port.string())
    | "early" | "live" | "vote" | "reduced" | "stale" | "quota" =>
      if _pair.active() then error end
      _pair = _ReceiverPair(_step)
      _port = 0
      let q =
        if (_step == "reduced") or (_step == "quota") then "0" else "61" end
      _run(_serve(path, _key, "0", q), _Capture(this), true)
    else
      let capture = _StepCapture(this, _step, "listening ")
      _run(_args(path)?, consume capture)
    end

  fun ref _helper_run(mode: String) =>
    let capture = _StepCapture(this, _step)
    _started(_StorageProc.start(_h.env, _helper, mode, _root, consume capture))

  fun ref _started(
    result: (proc.ProcessMonitor | proc.ProcessError),
    server: Bool = false)
  =>
    match \exhaustive\ result
    | let child: proc.ProcessMonitor =>
      if server then _pair.server = _PairMonitor(child)
      else _pair.peer = _PairMonitor(child)
      end
    | let err: proc.ProcessError => _fail(err.string())
    end

  fun _serve(dir: String, key: String, port: String, quota: String)
    : Array[String] val
  =>
    ["serve"; dir; key; "--port"; port; "--quota"; quota]

  fun _args(path: String): Array[String] val ? =>
    let wrong: String =
      if _key.at("1") then "2" + _key.trim(1) else "1" + _key.trim(1) end
    match _step
    | "missing" | "repeat" | "retry" | "bound-init" | "busy-init" =>
      ["init"; path]
    | "usage" =>
      if _dir.exists() or (not _dir.mkdir()) then error end
      ["init"; path; "extra"]
    | "bad-dir" => ["init"; path + "/.."]
    | "bad-id" => ["read"; path; "invalid"]
    | "bad-port" => _serve(path, _key, "65536", "1")
    | "bad-quota" => _serve(path, _key, "0", "01")
    | "first" =>
      let d = files.Directory(_dir)?
      try
        if d.entries()?.size() != 0 then error end
      else error
      then d.dispose()
      end
      ["init"; path]
    | "other" =>
      if not _other.mkdir() then error end
      ["init"; _other.path]
    | "foreign" => ["init"; _root.path]
    | "wrong-read" => ["read"; path; wrong]
    | "wrong-serve" => _serve(path, wrong, "0", "61")
    | "busy" | "broken" => _serve(path, _key, "0", "61")
    | "occupied" => _serve(_other.path, _second, _port.string(), "61")
    | "damage" =>
      _CommandScript.damage(_dir)?
      ["read"; path; _key]
    | "pending" | "unbound" | "committed" => ["read"; path; _key]
    else error
    end

  fun ref _run(
    args: Array[String] val,
    capture: proc.ProcessNotify iso,
    server: Bool = false)
  =>
    let auth = _h.env.root
    let argv = recover iso Array[String] end
    argv .> push(_cli.path) .> append(args) .> push("--ponymaxthreads=1")
    let child =
      proc.StartProcess(
        proc.StartProcessAuth(auth),
        bp.ApplyReleaseBackpressureAuth(auth),
        consume capture,
        _cli,
        consume argv,
        [])
    _started(child, server)

  be output(prefix: String) =>
    if _done then return end
    match _pair.output(prefix)
    | let port: U16 =>
      _port = port
      _advance()
    else _settle()
    end

  be finished(status: _Status, out: String, err: String, overflow: Bool) =>
    if _done then return end
    _pair.finished(true, status, out, err, overflow)
    if _step != "peer" then _pair.fail("server exited before peer") end
    _settle()

  be step_ready(tag_name: String, line: String) =>
    if not _done then _fail("unexpected step readiness") end

  be step_done(
    tag_name: String,
    status: _Status,
    out: String,
    err: String,
    overflow: Bool)
  =>
    if _done then return end
    if tag_name == "peer" then
      _pair.finished(false, status, out, err, overflow)
      _settle()
      return
    end
    _pair.peer = None
    match status
    | let e: proc.ProcessError if e.error_type is proc.WaitpidError =>
      _pair.uncertain = true
      _pair.fail("command wait failed")
    end
    if _pair.problem isnt None then
      _settle()
      return
    end
    try
      if tag_name != _step then error end
      if _step == "kill" then
        if not _ExpectExit.killed(_h, "rename", status, out, err, overflow, "")
        then error
        end
        _InitRemnants(_root, "rename")?
      else
        if overflow then error end
        let code = (status as proc.Exited).exit_code()
        _check(code, out, err)?
      end
    else
      _fail(status.string() + " stdout=" + out + " stderr=" + err)
      return
    end
    _advance()

  fun ref _check(code: I32, out: String, err: String) ? =>
    match _CommandScript.failure(_step)
    | let reason: String =>
      if (code != 1) or (out != "") or (err != reason) then error end
      return
    end
    if (code != 0) or (err != "") then error end
    match _step
    | "first" => _key = _CommandScript.id(out)?
    | "other" =>
      _second = _CommandScript.id(out)?
      if _second == _key then error end
    else
      if out != _CommandScript.transcript(_step, _key)? then error end
    end

  be dispose() => _fail("process deadline exceeded")

  be alarm_failed() => _fail("process timer failed")

  fun ref _fail(reason: String) =>
    if _done then return end
    _pair.fail(reason)
    _settle()

  fun ref _settle() =>
    if _pair.active() then return end
    if (_pair.problem is None) and (not _pair.uncertain) and
      (_index < _plan.size())
    then
      _advance()
      return
    end
    _done = true
    _timers.dispose()
    match _pair.problem
    | let err: String => _h.fail(_step + " " + err)
    end
    if _pair.uncertain then
      _h.fail("cleanup uncertain for " + _root.path)
    elseif not _root.remove() then
      _h.fail("cannot remove " + _root.path)
    end
    _h.complete((_pair.problem is None) and (not _pair.uncertain))
