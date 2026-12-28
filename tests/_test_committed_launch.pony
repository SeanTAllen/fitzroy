use files = "files"
use proc = "process"
use pt = "pony_test"
use time = "time"

class \nodoc\ iso _TestCommittedLaunch is pt.UnitTest
  fun name(): String => "integration/committed-launch/restart"

  fun apply(h: pt.TestHelper) ? =>
    let auth = files.FileAuth(h.env.root)
    let root = files.FilePath.mkdtemp(auth, "/tmp/fitz-launch-")?
    h.long_test(time.Nanos.from_seconds(45))
    h.dispose_when_done(_LaunchExample(h, root))

actor \nodoc\ _LaunchExample is (_RecProcOwner & _PairDeadline)
  let _h: pt.TestHelper
  let _root: files.FilePath
  let _timers: time.Timers = time.Timers
  let _plan: Array[String] val =
    [ "receiver"; "verify"; "other"; "parent"; "bad-id"; "closed"
      "init"; "repeat"
      "port"; "interval"; "lineage"; "wrong-id"; "wrong-lineage"
      "mismatch"; "unbound"; "used"; "first"; "snapshot"; "restart"; "final" ]
  var _index: USize = 0
  var _step: String = ""
  var _id: String = ""
  var _other: String = ""
  var _lineage: String = ""
  var _server: (proc.ProcessMonitor | None) = None
  var _worker: (proc.ProcessMonitor | None) = None
  var _sender: (proc.ProcessMonitor | None) = None
  var _receiver_port: U16 = 0
  var _input_port: U16 = 0
  var _seen: String = ""
  var _problem: (String | None) = None
  var _uncertain: Bool = false
  var _done: Bool = false

  new create(h: pt.TestHelper, root: files.FilePath) =>
    _h = h
    _root = root
    _timers(time.Timer(_PairAlarm(this), time.Nanos.from_seconds(35)))
    try
      for name in ["receiver"; "other"; "worker"].values() do
        if not files.FilePath.from(root, name, root.caps)?.mkdir() then
          error
        end
      end
      _next()
    else _fail("cannot create directories")
    end

  fun _path(name: String): String => files.Path.join(_root.path, name)

  fun ref _next() =>
    if _done or (_server isnt None) or (_worker isnt None) or
      (_sender isnt None)
    then
      return
    end
    if _problem isnt None then
      _finish()
      return
    end
    if _index == _plan.size() then
      if _seen != " verify unbound snapshot final" then
        _problem = "incomplete snapshot sequence" + _seen
      end
      _finish()
      return
    end
    try
      _step = _plan(_index)?
      _index = _index + 1
      _start()?
    else _fail("cannot start step")
    end

  fun ref _start() ? =>
    let d = _path("worker")
    let r = _path("receiver")
    let o = _path("other")
    match _step
    | "receiver" => _spawn(1, "receiver", ["init"; r])
    | "other" => _spawn(1, "receiver", ["init"; o])
    | "verify" | "snapshot" | "final" =>
      _spawn(1, "receiver", ["read"; r; _id])
    | "unbound" => _spawn(1, "receiver", ["read"; o; _other])
    | "mismatch" | "first" | "restart" =>
      _receiver_port = 0
      _input_port = 0
      let wrong = _step == "mismatch"
      if not wrong then
        _append(if _step == "first" then "A a\n!\n" else "a b\n!\n" end)?
      end
      let path = if wrong then o else r end
      let id = if wrong then _other else _id end
      _spawn(
        1,
        "receiver",
        ["serve"; path; id; "--port"; "0"; "--quota"; "4096"],
        true)
    | "parent" => _example(["init"; d + "/../worker"; _id])
    | "bad-id" => _example(["init"; d; "invalid"])
    | "closed" =>
      _spawn(
        2,
        "tests",
        ["--fitzroy-storage-helper"; "committed-init:closed"; _root.path])
    | "init" | "repeat" | "used" => _example(["init"; d; _id])
    | "port" => _example(["run"; d; _id; _lineage; "01"; "1"])
    | "interval" => _example(["run"; d; _id; _lineage; "1"; "0"])
    | "lineage" => _example(["run"; d; _id; "invalid"; "1"; "1"])
    | "wrong-id" => _example(["run"; d; _other; _lineage; "1"; "1"])
    | "wrong-lineage" => _example(["run"; d; _id; _other; "1"; "1"])
    else error
    end

  fun _append(text: String) ? =>
    let path = files.FilePath.from(_root, "input", _root.caps)?
    let file = files.CreateFile(path) as files.File
    try
      file.seek_end(0)
      if not file.write(text) then error end
    else error
    then file.dispose()
    end

  fun ref _example(args: Array[String] val, listen: Bool = false) =>
    _spawn(2, "committed_word_count", args, listen)

  fun ref _spawn(
    role: USize,
    binary: String,
    args: Array[String] val,
    listen: Bool = false)
  =>
    match \exhaustive\ _RecSpawn(_h.env, binary, args, this, role, listen)
    | let p: proc.ProcessMonitor =>
      match role
      | 1 => _server = p
      | 2 => _worker = p
      | 3 => _sender = p
      end
    | let _: proc.ProcessError => _fail("cannot spawn " + binary)
    end

  be proc_listening(run_id: USize, port: U16) =>
    if _done or (_problem isnt None) then return end
    if port == 0 then
      _fail("zero port")
    elseif (run_id == 1) and (_receiver_port == 0) then
      _receiver_port = port
      let every = if _step == "restart" then "1" else "2" end
      _example(
        ["run"; _path("worker"); _id; _lineage; port.string(); every], true)
    elseif (run_id == 2) and (_input_port == 0) and (_step != "mismatch") then
      _input_port = port
      _spawn(
        3,
        "replay_sender",
        ["127.0.0.1"; port.string(); _path("input"); "lines"])
    else _fail("unexpected listener")
    end

  be proc_done(
    run_id: USize,
    status: _Status,
    out: String,
    err: String,
    overflow: Bool)
  =>
    match run_id
    | 1 => _server = None
    | 2 => _worker = None
    | 3 => _sender = None
    end
    match status
    | let e: proc.ProcessError if e.error_type is proc.WaitpidError =>
      _uncertain = true
    end
    if _problem is None then
      try
        if overflow then error end
        let code = (status as proc.Exited).exit_code()
        (let stdout, let stderr) = _expect(run_id, out)?
        let expected: I32 = if stderr == "" then 0 else 1 end
        if (code != expected) or (out != stdout) or (err != stderr) then
          error
        end
      else
        _fail("unexpected role " + run_id.string() + "\n" + out + err)
        return
      end
    end
    _next()

  fun ref _expect(role: USize, out: String): (String, String) ? =>
    let prefix = "Word Count / Input / "
    let config = prefix + "config / "
    let storage = prefix + "checkpoint / storage / "
    match _step
    | "receiver" => _id = _CommandScript.id(out)?
    | "other" =>
      _other = _CommandScript.id(out)?
      if _other == _id then error end
    | "init" =>
      _lineage = _CommandScript.id(out)?
      if _lineage == _other then error end
    | "repeat" => return (_lineage + "\n", "")
    | "verify" | "unbound" | "snapshot" | "final" =>
      _seen = _seen + " " + _step
      return (_snapshot()?, "")
    | "parent" | "port" | "interval" =>
      return ("", _LaunchUsage())
    | "closed" =>
      let path = files.FilePath.from(_root, "worker", _root.caps)?
      let d = files.Directory(path)?
      try
        if d.entries()?.size() != 0 then error end
      else error
      then d.dispose()
      end
      return ("", "Job / Input / worker / stdout / open failed\n")
    | "bad-id" => return ("", config + "invalid receiver ID\n")
    | "lineage" => return ("", config + "invalid worker lineage\n")
    | "wrong-id" =>
      return ("", storage + "incompatible output description\n")
    | "wrong-lineage" =>
      return ("", storage + "output lineage mismatch\n")
    | "used" => return ("", storage + "output already in use\n")
    | "mismatch" =>
      if _receiver_port == 0 then error end
      if role == 1 then
        return (_listening(_receiver_port), "receiver / fence / mismatch\n")
      end
      return ("", prefix + "output / hello / receiver rejected / mismatch\n")
    | "first" | "restart" =>
      if (_receiver_port == 0) or (_input_port == 0) then error end
      let n = if _step == "first" then "2" else "4" end
      match role
      | 1 => return (_listening(_receiver_port) + "confirmed\n", "")
      | 2 =>
        return (_listening(_input_port) + "ready\nrecords " + n + "\n", "")
      | 3 => return ("", "")
      else error
      end
    else error
    end
    (out, "")

  fun _listening(port: U16): String =>
    "listening 127.0.0.1 " + port.string() + "\n"

  fun _snapshot(): String ? =>
    match _step
    | "verify" => return _CommandScript.transcript("unbound", _id)?
    | "unbound" => return _CommandScript.transcript("unbound", _other)?
    end
    let first: String =
      "binding " + _lineage + " 6c696e6573 776f72642d746f74616c2f31\n" +
        "interval 2 1 2 2\nrecord 1 1 1 000000000000000161\n" +
        "record 2 1 2 000000000000000261\n"
    let start: String = "snapshot 1 " + _id + " "
    if _step == "snapshot" then return start + "2\n" + first + "end 2\n" end
    start + "4\n" + first +
      "interval 3 2 3 2\nrecord 1 3 1 000000000000000361\n" +
      "record 2 3 2 000000000000000162\ninterval 3 3 4 0\nend 4\n"

  fun ref _finish() =>
    _done = true
    _timers.dispose()
    if _uncertain then _h.fail("cleanup uncertain for " + _root.path)
    elseif not _root.remove() then _h.fail("cannot remove " + _root.path)
    end
    match _problem
    | let reason: String => _h.fail(_step + " / " + reason)
    end
    _h.complete((_problem is None) and (not _uncertain))

  fun ref _fail(reason: String) =>
    if _done or (_problem isnt None) then return end
    _problem = reason
    match _server
    | let s: proc.ProcessMonitor => s.dispose()
    end
    match _worker
    | let w: proc.ProcessMonitor => w.dispose()
    end
    match _sender
    | let r: proc.ProcessMonitor => r.dispose()
    end
    _next()

  be dispose() => _fail("timeout")
  be alarm_failed() => _fail("timer failure")

primitive \nodoc\ _LaunchUsage
  fun apply(): String =>
    "usage: committed_word_count init DIR RECEIVER_ID\n" +
      "       committed_word_count run DIR RECEIVER_ID LINEAGE " +
      "RECEIVER_PORT EVERY_FRAMES\n"

  fun tests(test: pt.PonyTest) =>
    let program = "committed_word_count"
    let id = _CommandScript.fixed()
    test(_TestStartup.with_args(program, "missing", [], apply()))
    test(_TestStartup.with_args(program, "empty", ["init"; ""; id], apply()))
    test(
      _TestStartup.with_args(
        program, "extra", ["init"; "."; id; "extra"], apply()))
    for port in ["0"; "x"; "65536"].values() do
      test(
        _TestStartup.with_args(
          program,
          "port-" + port,
          ["run"; "."; id; id; port; "1"],
          apply()))
    end
    for every in ["01"; "x"; "18446744073709551616"].values() do
      test(
        _TestStartup.with_args(
          program,
          "interval-" + every,
          ["run"; "."; id; id; "1"; every],
          apply()))
    end
