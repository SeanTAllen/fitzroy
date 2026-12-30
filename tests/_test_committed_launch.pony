use files = "files"
use net = "net"
use proc = "process"
use pt = "pony_test"
use signals = "signals"
use time = "time"

class \nodoc\ iso _TestCommittedLaunch is pt.UnitTest
  fun name(): String => "integration/committed-launch/restart"

  fun apply(h: pt.TestHelper) ? =>
    let auth = files.FileAuth(h.env.root)
    let root = files.FilePath.mkdtemp(auth, "/tmp/fitz-launch-")?
    h.long_test(time.Nanos.from_seconds(45))
    h.dispose_when_done(_LaunchExample(h, root))

class \nodoc\ iso _TestPairLaunch is pt.UnitTest
  fun name(): String => "integration/committed-launch/pair"

  fun apply(h: pt.TestHelper) ? =>
    let auth = files.FileAuth(h.env.root)
    let root = files.FilePath.mkdtemp(auth, "/tmp/fitz-launch-pair-")?
    h.long_test(time.Nanos.from_seconds(55))
    h.dispose_when_done(_LaunchExample(h, root, _LaunchPair))

class \nodoc\ iso _TestWindowLaunch is pt.UnitTest
  let _override: Bool
  let _status: Bool

  new iso create(override': Bool, status': Bool = false) =>
    _override = override'
    _status = status'

  fun name(): String =>
    "integration/committed-launch/window-" +
      (if _override then "three" else "default" end) +
      if _status then "/status" else "" end

  fun apply(h: pt.TestHelper) ? =>
    let root = _RecDir.make(files.FileAuth(h.env.root), "fitz-window-launch-")?
    h.long_test(time.Nanos.from_seconds(45))
    h.dispose_when_done(
      _LaunchExample(h, root, _LaunchWindows(_override, _status)))

class \nodoc\ val _LaunchWindows
  let _override: Bool
  let status: Bool

  new val create(override': Bool, status': Bool) =>
    _override = override'
    status = status'

  fun input(): String =>
    let deposit = "\x00\x00\x00\x11" + _PaymentBody('a', 0, 3000)
    deposit.repeat_str(5)

  fun run(
    dir: String,
    id: String,
    lineage: String,
    port: String,
    service: String = "0")
    : Array[String] val
  =>
    let args =
      recover iso ["run"; dir; "demo"; "count"; id; lineage; port] end
    if _override then args.push("3") end
    if status then args .> push("status") .> push(service) end
    consume args

  fun snapshot(id: String, lineage: String): String =>
    let start =
      "snapshot 2 " + id + " 5\nbinding " + lineage +
        " 64656d6f 616c6572742f746578742f31\n"
    // Frame four closes the first group at 12000. END closes the last at 3000.
    let group =
      "record 1 4 1 4465706f736974416c65727420666f7220613a2031323030300a\n"
    let last =
      "record 1 0 1 4465706f736974416c65727420666f7220613a20333030300a\n" +
        "end 5\n"
    if _override then
      start + "interval 1 1 3 0\ninterval 1 2 5 1\n" + group +
        "interval 1 3 5 1\n" + last
    else
      start + "interval 1 1 2 0\ninterval 1 2 4 1\n" + group +
        "interval 1 3 5 0\ninterval 1 4 5 1\n" + last
    end

primitive \nodoc\ _LaunchSingle
primitive \nodoc\ _LaunchPair

actor \nodoc\ _LaunchExample is
  (_RecProcOwner & _PairDeadline & net.TCPListenerActor & _StatusProbe)
  let _h: pt.TestHelper
  let _root: files.FilePath
  let _timers: time.Timers = time.Timers
  let _paired: Bool
  let _windows: (_LaunchWindows | None)
  let _load: (_CommittedLoad | None)
  let _plan: Array[String] val
  let _single: Array[String] val =
    [ "receiver"; "verify"; "other"; "parent"; "bad-id"; "closed"
      "init"; "status-occupied"; "status-conflict"; "status-lineage"; "repeat"
      "port"; "interval"; "lineage"; "wrong-id"; "wrong-lineage"
      "mismatch"; "unbound"; "used"; "first"; "snapshot"; "restart"; "final" ]
  let _pair: Array[String] val =
    [ "receiver"; "verify"; "cancel"; "closed"; "no-codec"; "no-stdout"
      "announce"; "status-occupied"; "status-conflict"; "peer-conflict"
      "status-store"; "locked"; "connect-init"; "connect-again"
      "invalid-cluster"
      "listen-init"; "listen-again"; "zero-peer"; "preflight"
      "first"; "snapshot"
      "restart"; "final"; "empty"; "unchanged" ]
  var _peer_worker: (proc.ProcessMonitor | None) = None
  var _occupied: net.TCPListener = net.TCPListener.none()
  var _retries: USize = 0
  var _held: String = ""
  var _status: String = ""
  var _peer_status: String = ""
  var _checks: (_StatusChecks | None) = None
  var _peer: U16 = 0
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

  new create(
    h: pt.TestHelper,
    root: files.FilePath,
    mode: (_LaunchSingle | _LaunchPair | _CommittedLoad | _LaunchWindows)
      = _LaunchSingle)
  =>
    _windows =
      match mode
      | let windows: _LaunchWindows => windows
      end
    _load =
      match mode
      | let data: _CommittedLoad => data
      end
    _paired = (mode is _LaunchPair) or (_load isnt None)
    _plan =
      match \exhaustive\ mode
      | _LaunchSingle => _single
      | _LaunchPair => _pair
      | let windows: _LaunchWindows =>
        if windows.status then
          [ "receiver"; "verify"; "init"; "status-occupied"; "replay-occupied"
            "run-occupied"; "first"; "snapshot" ]
        else ["receiver"; "verify"; "init"; "first"; "snapshot"]
        end
      | let _: _CommittedLoad =>
        [ "receiver"; "verify"; "connect-init"; "listen-init"
          "first"; "snapshot"; "restart"; "final"; "empty"; "unchanged" ]
      end
    _h = h
    _root = root
    let limit: U64 =
      match mode
      | let batch: _CommittedLoad if batch.intervals > 2 => 590
      else if _paired then 45 else 35 end
      end
    _timers(time.Timer(_PairAlarm(this), time.Nanos.from_seconds(limit)))
    try
      let extra = if _paired then "listener" else "other" end
      for name in ["receiver"; extra; "worker"].values() do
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
      (_sender isnt None) or (_peer_worker isnt None)
    then
      return
    end
    if _problem isnt None then
      _finish()
      return
    end
    if _index == _plan.size() then
      let expected =
        if _windows isnt None then " verify snapshot"
        elseif _paired then " verify snapshot final unchanged"
        else " verify unbound snapshot final"
        end
      if _seen != expected then
        _problem = "incomplete snapshot sequence" + _seen
      end
      _finish()
      return
    end
    try
      _step = _plan(_index)?
      _retries = 0
      _index = _index + 1
      _start()?
    else _fail("cannot start step")
    end

  fun _directory_error(name: String): (String | None) =>
    try
      let path = files.FilePath.from(_root, name, _root.caps)?
      let dir = files.Directory(path)?
      let entries: Array[String] val =
        try dir.entries()?
        else error
        then dir.dispose()
        end
      let expected = ["pair.lock"; "pair.epoch"; "pair.current"]
      if entries.size() == expected.size() then
        var found: USize = 0
        for file in expected.values() do
          if entries.contains(file, {(a, b) => a == b }) then
            found = found + 1
          end
        end
        if found == expected.size() then return None end
      end
      name + " / unexpected checkpoint files [" + ", ".join(entries.values()) +
        "]"
    else
      name + " / cannot read checkpoint directory"
    end

  fun ref _reserve_port() =>
    _occupied =
      net.TCPListener(
        net.TCPListenAuth(_h.env.root), "127.0.0.1", "0", this, net.IP4)

  fun ref _listener(): net.TCPListener => _occupied

  fun ref _on_listening() =>
    if _done or (_problem isnt None) then
      _occupied.close()
      return
    end
    _held = _occupied.local_address().port().string()
    if _step != "status-occupied" then
      _occupied.close()
      return
    end
    if _window_status() then
      // Use the held port as the sink too, so no other receiver gets test data.
      _spawn(2, "alerts_windowed", [_held; "count"; "status"; _held])
    elseif _paired then
      _example(
        ["listen"; _path("worker"); _id; _id; "1"; "1"; "0"; "status"; _held])
    else
      _example(["run"; _path("worker"); _id; _other; "1"; "1"; "status"; _held])
    end

  fun ref _on_listen_failure() => _fail("cannot reserve status port")

  fun ref _on_accept(fd: U32): net.TCPConnectionActor ? => error

  fun ref _on_closed() =>
    if _done or (_problem isnt None) then return end
    if _step == "peer-conflict" then
      _example(
        ["listen"; _path("worker"); _id; _id; "1"; "1"; _held; "status"; _held])
    elseif _step == "status-conflict" then
      if _paired then
        _example(
          [ "connect"; _path("worker"); _id; _id; _held; "1"; "1"; "status"
            _held ])
      else
        _example(
          ["run"; _path("worker"); _id; _lineage; _held; "1"; "status"; _held])
      end
    end

  fun ref _start() ? =>
    let d = _path("worker")
    let r = _path("receiver")
    let o = _path("other")
    match _step
    | "receiver" => _spawn(1, "receiver", ["init"; r])
    | "other" => _spawn(1, "receiver", ["init"; o])
    | "verify" | "snapshot" | "final" | "unchanged" =>
      var limit: (USize | None) = None
      match _load
      | let batch: _CommittedLoad if _step != "verify" =>
        for name in ["worker"; "listener"].values() do
          match _directory_error(name)
          | let problem: String =>
            _fail(problem)
            return
          end
        end
        limit = batch.snapshot(_id, _lineage, _step == "snapshot").size()
      end
      _spawn(1, "receiver", ["read"; r; _id] where stdout_limit = limit)
    | "unbound" => _spawn(1, "receiver", ["read"; o; _other])
    | "connect-init" | "connect-again" =>
      _example(["init-connector"; d; _id])
    | "invalid-cluster" =>
      _example(["init-listener"; _path("listener"); _id; "invalid"])
    | "listen-init" | "listen-again" =>
      _example(["init-listener"; _path("listener"); _id; _lineage])
    | "zero-peer" =>
      _example(["connect"; d; _id; _lineage; "1"; "1"; "0"])
    | "mismatch" | "preflight" | "first" | "restart" | "empty" =>
      _peer = 0
      _receiver_port = 0
      _input_port = 0
      _status = ""
      _peer_status = ""
      let wrong = _step == "mismatch"
      match (_load, _step)
      | (let batch: _CommittedLoad, "first") => _append(batch.input)?
      | (let _: _CommittedLoad, "restart") => _append("b a\n!\n")?
      | (None, "first") =>
        match _windows
        | let windows: _LaunchWindows => _append(windows.input())?
        else _append("A a\n!\n")?
        end
      | (None, "restart") =>
        _append(if _paired then "a b b\n!\n" else "a b\n!\n" end)?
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
    | "locked" | "cancel" | "announce" | "closed" | "no-codec" | "no-stdout" =>
      let mode =
        if _paired then "committed-pair:" + _step
        else "committed-init:closed"
        end
      _spawn(
        2,
        "tests",
        ["--fitzroy-storage-helper"; mode; _root.path])
    | "init" if _windows isnt None =>
      _spawn(2, "alerts_windowed", ["init"; d; "demo"; "count"; _id])
    | "init" | "repeat" | "used" => _example(["init"; d; _id])
    | "status-occupied" => _reserve_port()
    | "replay-occupied" =>
      _spawn(
        2,
        "alerts_windowed",
        [_held; "checkpoint"; o; "demo"; "status"; _held])
    | "run-occupied" =>
      let windows = _windows as _LaunchWindows
      _spawn(2, "alerts_windowed", windows.run(d, _id, _lineage, _held, _held))
    | "status-conflict" => _occupied.close()
    | "peer-conflict" => _reserve_port()
    | "status-store" =>
      _example(["connect"; d; _id; _id; "1"; "1"; "1"; "status"; "0"])
    | "status-lineage" =>
      _example(["run"; d; _id; _other; "1"; "1"; "status"; "0"])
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
    listen: Bool = false,
    stdout_limit: (USize | None) = None)
  =>
    match \exhaustive\
      _RecSpawn(
        _h.env, binary, args, this, role, listen, role == 4, stdout_limit)
    | let p: proc.ProcessMonitor =>
      match role
      | 1 => _server = p
      | 2 => _worker = p
      | 3 => _sender = p
      | 4 => _peer_worker = p
      end
    | let _: proc.ProcessError => _fail("cannot spawn " + binary)
    end

  fun _window_status(): Bool =>
    match _windows
    | let windows: _LaunchWindows => windows.status
    else false
    end

  fun _query_pair(): Bool =>
    _paired and (_load is None) and ((_step == "restart") or (_step == "empty"))

  be proc_listening(run_id: USize, port: U16) =>
    if _done or (_problem isnt None) then return end
    let every = if _step == "restart" then "1" else "2" end
    if port == 0 then
      _fail("zero port")
    elseif (run_id == 1) and (_receiver_port == 0) then
      _receiver_port = port
      match _windows
      | let windows: _LaunchWindows =>
        _spawn(
          2,
          "alerts_windowed",
          windows.run(_path("worker"), _id, _lineage, port.string()),
          true)
      | None if _query_pair() =>
        _spawn(
          4,
          "committed_word_count",
          [ "listen"; _path("listener"); _id; _lineage; port.string(); every
            "0"; "status"; "0" ],
          true)
      | None if _paired =>
        _spawn(
          4,
          "committed_word_count",
          [ "listen"; _path("listener"); _id; _lineage; port.string(); every
            "0" ],
          true)
      | None if _step == "restart" =>
        _example(
          [ "run"; _path("worker"); _id; _lineage; port.string(); every
            "status"; "0" ],
          true)
      else
        _example(
          ["run"; _path("worker"); _id; _lineage; port.string(); every], true)
      end
    elseif (run_id == 4) and (_peer == 0) and (_receiver_port != 0) then
      if _query_pair() and (_peer_status == "") then
        _fail("missing peer status address")
        return
      end
      _peer = port
      let id = if _step == "preflight" then "invalid" else _lineage end
      _example(
        [ "connect"; _path("worker"); _id; id; _receiver_port.string()
          every; port.string() ],
        true)
    elseif (run_id == 2) and (_input_port == 0) and (_step != "mismatch") then
      if _step == "preflight" then
        _fail("invalid connector listened")
        return
      end
      _input_port = port
      if _window_status() then _fail("missing window status address")
      elseif _windows isnt None then _send_transactions()
      elseif _query_pair() and (_step == "empty") then
        _check(_StatusChecks.committed_pair("", _peer_status, 2))
      elseif (_step == "restart") and (_load is None) then
        _fail("missing worker status address")
      else _send_lines()
      end
    else _fail("unexpected listener")
    end

  be proc_status(run_id: USize, status: String, port: U16) =>
    if _done or (_problem isnt None) then return end
    if (port == 0) or (_checks isnt None) then
      _fail("invalid status announcement")
    elseif (run_id == 2) and _window_status() and (_status == "") then
      _status = status
      _input_port = port
      _check(_StatusChecks.window(status, 0))
    elseif (run_id == 4) and _query_pair() and (_peer_status == "") then
      _peer_status = status
      _peer = port
      _check(_StatusChecks.peer_waiting(status, false))
    elseif (run_id == 2) and (_step == "restart") and (_status == "") and
      (_load is None)
    then
      _status = status
      _input_port = port
      if _paired then
        _check(_StatusChecks.committed_pair(status, _peer_status, 1))
      else _check(_StatusChecks.replay(status, 1))
      end
    else _fail("unexpected status address")
    end

  fun ref _check(checks: _StatusChecks) =>
    _checks = checks
    if not checks.start_next(this, _h.env.root) then _fail("no queries") end

  be failed(reason: String) => _fail(reason)

  be status_received() =>
    if _done or (_problem isnt None) then return end
    match _checks
    | let checks: _StatusChecks =>
      if checks.start_next(this, _h.env.root) then return end
    else
      _fail("unexpected status reply")
      return
    end
    _checks = None
    if _input_port == 0 then
      if _step == "restart" then
        _example(
          [ "connect"; _path("worker"); _id; _lineage; _receiver_port.string()
            "1"; _peer.string(); "status"; "0" ],
          true)
      else
        _example(
          [ "connect"; _path("worker"); _id; _lineage; _receiver_port.string()
            "2"; _peer.string() ],
          true)
      end
    elseif _window_status() then _send_transactions()
    elseif _step == "empty" then
      _spawn(3, "tests", ["--fitzroy-end-sender"; _input_port.string()])
    else _send_lines()
    end

  fun ref _send_transactions() =>
    _spawn(
      3,
      "replay_sender",
      ["127.0.0.1"; _input_port.string(); _path("input"); "demo"; "u32-be"])

  fun ref _send_lines() =>
    _spawn(
      3,
      "replay_sender",
      ["127.0.0.1"; _input_port.string(); _path("input"); "lines"])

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
    | 4 => _peer_worker = None
    end
    match status
    | let e: proc.ProcessError if e.error_type is proc.WaitpidError =>
      _uncertain = true
    end
    if _problem is None then
      try
        if overflow then
          _fail("output limit exceeded for role " + run_id.string())
          return
        end
        if _step == "preflight" then
          _preflight(run_id, status, out, err)?
          _next()
          return
        end
        if ((_step == "status-conflict") or (_step == "peer-conflict")) and
          _StatusConflict.retry(status, out, err, _retries)
        then
          _retries = _retries + 1
          _reserve_port()
          return
        end
        let code = (status as proc.Exited).exit_code()
        (let stdout, let stderr) = _expect(run_id, out)?
        let expected: I32 = if stderr == "" then 0 else 1 end
        if (code != expected) or (out != stdout) or (err != stderr) then
          _CheckStream(_h, "stdout", stdout, out)
          _CheckStream(_h, "stderr", stderr, err)
          let detail = if err != stderr then "\n" + err else "" end
          _fail(
            "unexpected role " + run_id.string() + " result, expected exit " +
              expected.string() + ", got " + code.string() + detail)
          return
        end
      else
        let detail = if _load is None then out + err else err end
        _fail("unexpected role " + run_id.string() + " result\n" + detail)
        return
      end
    end
    _next()

  fun ref _preflight(role: USize, status: _Status, out: String, err: String)
    ?
  =>
    if (_peer == 0) or (_receiver_port == 0) then error end
    if role == 2 then
      if ((status as proc.Exited).exit_code() != 1) or (out != "") or
        (err != "Word Count / Input / config / invalid cluster ID\n")
      then
        error
      end
      (_peer_worker as proc.ProcessMonitor).dispose()
      (_server as proc.ProcessMonitor).dispose()
      return
    end
    let signal = (status as proc.Signaled).signal()
    if (_worker isnt None) or (err != "") or
      ((signal != signals.Sig.term()) and (signal != signals.Sig.kill()))
    then
      error
    end
    let expected =
      match role
      | 1 => _listening(_receiver_port)
      | 4 => "peer 127.0.0.1 " + _peer.string() + "\n"
      else error
      end
    if out != expected then error end

  fun ref _expect(role: USize, out: String): (String, String) ? =>
    let prefix = "Word Count / Input / "
    let config = prefix + "config / "
    let storage = prefix + "checkpoint / storage / "
    match _step
    | "receiver" => _id = _CommandScript.id(out)?
    | "other" =>
      _other = _CommandScript.id(out)?
      if _other == _id then error end
    | "init" | "connect-init" =>
      _lineage = _CommandScript.id(out)?
      if _lineage == _other then error end
    | "invalid-cluster" => return ("", config + "invalid cluster ID\n")
    | "repeat" | "connect-again" | "listen-init" | "listen-again" =>
      return (_lineage + "\n", "")
    | "verify" | "unbound" | "snapshot" | "final" | "unchanged" =>
      _seen = _seen + " " + _step
      return (_snapshot()?, "")
    | "parent" | "port" | "interval" | "zero-peer" =>
      return ("", _LaunchUsage())
    | "locked" =>
      return ("", "Job / Input / checkpoint / storage / store locked\n")
    | "cancel" | "announce" =>
      return ("", "Job / worker / stdout / write failed\n")
    | "closed" | "no-codec" | "no-stdout" =>
      let path = files.FilePath.from(_root, "worker", _root.caps)?
      let d = files.Directory(path)?
      try
        if d.entries()?.size() != 0 then error end
      else error
      then d.dispose()
      end
      if _step == "no-codec" then
        return ("", "Job / Input / config / input / missing codec\n")
      end
      return ("", "Job / Input / worker / stdout / open failed\n")
    | "bad-id" => return ("", config + "invalid receiver ID\n")
    | "lineage" => return ("", config + "invalid worker lineage\n")
    | "wrong-id" =>
      return ("", storage + "incompatible output description\n")
    | "status-occupied" | "replay-occupied" | "run-occupied" =>
      let label =
        if _window_status() then "Alerts / Transactions / " else prefix end
      return ("", label + "status / listen failed\n")
    | "status-conflict" | "peer-conflict" =>
      return ("", prefix + "status / port conflict\n")
    | "status-store" =>
      (let number, _) = _StatusAddress(out)?
      return
        ( "status 127.0.0.1 " + number + "\n"
        , storage + "missing lock\n" )
    | "status-lineage" =>
      (let number, _) = _StatusAddress(out)?
      return
        ( "status 127.0.0.1 " + number + "\n"
        , storage + "output lineage mismatch\n" )
    | "wrong-lineage" =>
      return ("", storage + "output lineage mismatch\n")
    | "used" => return ("", storage + "output already in use\n")
    | "mismatch" =>
      if _receiver_port == 0 then error end
      if role == 1 then
        return (_listening(_receiver_port), "receiver / fence / mismatch\n")
      end
      return ("", prefix + "output / hello / receiver rejected / mismatch\n")
    | "first" | "restart" | "empty" =>
      if _paired and (_peer == 0) then error end
      if (_receiver_port == 0) or (_input_port == 0) then error end
      let n =
        match _load
        | let batch: _CommittedLoad => batch.position(_step == "first")
        | None if _windows isnt None => "5"
        else if _step == "first" then "2" else "4" end
        end
      match role
      | 1 => return (_listening(_receiver_port) + "confirmed\n", "")
      | 2 =>
        let line =
          if _window_status() or ((_step == "restart") and (_load is None)) then
            if (_status == "") or (_checks isnt None) then error end
            "status 127.0.0.1 " + _status + "\n"
          else ""
          end
        let address = line + _listening(_input_port)
        return (address + "ready\nrecords " + n + "\n", "")
      | 3 if (_step == "empty") and (_load is None) =>
        return ("resume 4 lines\nend 4\nclosed\n", "")
      | 3 => return ("", "")
      | 4 =>
        let line: String = "peer 127.0.0.1 " + _peer.string() + "\n"
        let address =
          if _query_pair() then
            if _peer_status == "" then error end
            "status 127.0.0.1 " + _peer_status + "\n" + line
          else line
          end
        return (address + "records " + n + "\n", "")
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
    match _windows
    | let windows: _LaunchWindows => return windows.snapshot(_id, _lineage)
    end
    match _load
    | let batch: _CommittedLoad =>
      return batch.snapshot(_id, _lineage, _step == "snapshot")
    end
    let epoch = if _paired then "1" else "2" end
    let next = if _paired then "2" else "3" end
    let first: String =
      "binding " + _lineage + " 6c696e6573 776f72642d746f74616c2f31\n" +
        "interval " + epoch + " 1 2 2\nrecord 1 1 1 000000000000000161\n" +
        "record 2 1 2 000000000000000261\n"
    let start: String = "snapshot 1 " + _id + " "
    if _step == "snapshot" then return start + "2\n" + first + "end 2\n" end
    let rows = if _paired then "3" else "2" end
    let extra = if _paired then "record 3 3 3 000000000000000262\n" else "" end
    start + "4\n" + first +
      "interval " + next + " 2 3 " + rows + "\n" +
      "record 1 3 1 000000000000000361\n" +
      "record 2 3 2 000000000000000162\n" + extra +
      "interval " + next + " 3 4 0\nend 4\n"

  fun ref _finish() =>
    _done = true
    _timers.dispose()
    _occupied.close()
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
    match _peer_worker
    | let l: proc.ProcessMonitor => l.dispose()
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
      "RECEIVER_PORT EVERY_FRAMES [status PORT]\n" +
      "       committed_word_count init-connector DIR RECEIVER_ID\n" +
      "       committed_word_count init-listener DIR RECEIVER_ID CLUSTER\n" +
      "       committed_word_count (listen|connect) DIR RECEIVER_ID " +
      "CLUSTER RECEIVER_PORT EVERY_FRAMES PEER_PORT [status PORT]\n"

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
    for (label, args) in
      [ as (String, Array[String] val):
        ("status-missing", ["run"; "."; id; id; "1"; "1"; "status"])
        ("status-label", ["run"; "."; id; id; "1"; "1"; "other"; "0"])
        ("status-leading-zero", ["run"; "."; id; id; "1"; "1"; "status"; "01"])
        ("status-large", ["run"; "."; id; id; "1"; "1"; "status"; "65536"])
        ("status-extra", ["run"; "."; id; id; "1"; "1"; "status"; "0"; "x"])
        ("listen-short", ["listen"; "."; id; id; "1"; "1"; "0"; "status"])
        ("connect-label", ["connect"; "."; id; id; "1"; "1"; "1"; "s"; "0"])
        ( "listen-leading-zero"
        , ["listen"; "."; id; id; "1"; "1"; "0"; "status"; "01"] )
        ( "connect-overflow"
        , ["connect"; "."; id; id; "1"; "1"; "1"; "status"; "65536"] )
        ( "listen-extra"
        , ["listen"; "."; id; id; "1"; "1"; "0"; "status"; "0"; "x"] )
      ].values()
    do
      test(_TestStartup.with_args(program, label, args, apply()))
    end
    for every in ["01"; "x"; "18446744073709551616"].values() do
      test(
        _TestStartup.with_args(
          program,
          "interval-" + every,
          ["run"; "."; id; id; "1"; every],
          apply()))
    end
    test(
      _TestStartup.with_args(
        program,
        "peer-01",
        ["connect"; "."; id; id; "1"; "1"; "01"],
        apply()))
