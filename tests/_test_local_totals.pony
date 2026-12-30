use bp = "backpressure"
use files = "files"
use net = "net"
use pt = "pony_test"
use proc = "process"
use time = "time"

class \nodoc\ iso _TestLocalTotals is pt.UnitTest
  let _mode: String

  new iso create(mode: String) => _mode = mode

  fun name(): String => "integration/local-totals/" + _mode

  fun apply(h: pt.TestHelper) ? =>
    let path = files.Path.join(files.Path.dir(h.env.args(0)?), "local_totals")
    let binary = files.FilePath(files.FileAuth(h.env.root), path)
    h.long_test(time.Nanos.from_seconds(20))
    let test = _TotalsProbe(h, binary, _mode)
    h.dispose_when_done(test)
    let timers = time.Timers
    h.dispose_when_done(timers)
    timers(time.Timer(_TotalsTimeout(test), time.Nanos.from_seconds(15)))

class \nodoc\ iso _TotalsTimeout is time.TimerNotify
  let _probe: _TotalsProbe

  new iso create(probe: _TotalsProbe) => _probe = probe

  fun ref apply(timer: time.Timer, count: U64): Bool =>
    _probe.failed("timed out")
    false

actor \nodoc\ _TotalsChild is _Observer
  let _probe: _TotalsProbe
  let _left: Bool

  new create(probe: _TotalsProbe, left: Bool) =>
    _probe = probe
    _left = left

  be output(prefix: String) => _probe.output(_left, prefix)

  be finished(status: _Status, out: String, err: String, overflow: Bool) =>
    _probe.finished(_left, status, out, err, overflow)

actor \nodoc\ _TotalsProbe is _ReceiverOwner
  let _h: pt.TestHelper
  let _binary: files.FilePath
  let _mode: String
  let _units: Bool
  let _receiver: _Receiver
  var _sink: String = ""
  var _left: (proc.ProcessMonitor | None) = None
  var _right: (proc.ProcessMonitor | None) = None
  var _peer: String = ""
  var _a: String = ""
  var _b: String = ""
  var _client_a: (_MergeClient | None) = None
  var _client_b: (_MergeClient | None) = None
  var _bytes: String = ""
  var _closed: Bool = false
  var _stopped: Bool = false

  new create(h: pt.TestHelper, binary: files.FilePath, mode: String) =>
    _h = h
    _binary = binary
    _units = mode.at("units")
    _mode = if mode.at("units-") then mode.trim(6) else mode end
    _receiver =
      _Receiver(this, net.TCPListenAuth(h.env.root), false, mode.at("bind-"))

  be listened(port: U16) =>
    if _stopped then return end
    _sink = port.string()
    _start(false, "0")

  fun ref _start(left: Bool, port: String) =>
    let role = if left then "connect" else "listen" end
    let sink = if left and (_mode == "mismatch") then "1" else _sink end
    let args: Array[String] val =
      if _units then
        [_binary.path; sink; role; port; "units"; "--ponymaxthreads=2"]
      elseif _mode.at("bind-") then
        let a = if _mode == "bind-left" then sink else "0" end
        let b = if _mode == "bind-left" then "0" else sink end
        [_binary.path; sink; role; port; a; b; "--ponymaxthreads=2"]
      else
        [_binary.path; sink; role; port; "--ponymaxthreads=2"]
      end
    match \exhaustive\ proc.StartProcess(
      proc.StartProcessAuth(_h.env.root),
      bp.ApplyReleaseBackpressureAuth(_h.env.root),
      _Capture(_TotalsChild(this, left)),
      _binary,
      args,
      [])
    | let child: proc.ProcessMonitor =>
      if left then _left = child else _right = child end
      child.done_writing()
    | let err: proc.ProcessError => _fail(err.string())
    end

  be output(left: Bool, prefix: String) =>
    if _stopped then return end
    try
      let lines = prefix.split("\n")
      if left then _a = _port(lines(0)?, "listening")?
      else
        if _peer == "" then
          _peer = _port(lines(0)?, "peer")?
          _start(true, _peer)
        end
        if prefix.count("\n") >= 2 then _b = _port(lines(1)?, "listening")? end
      end
      _send()
    else _fail("invalid address " + prefix)
    end

  fun _port(line: String, kind: String): String ? =>
    let marker: String val = kind + " 127.0.0.1 "
    if not line.at(marker) then error end
    let port = line.trim(marker.size())
    if port.u16()? == 0 then error end
    port

  fun ref _send() =>
    if (_a == "") or (_b == "") then return end
    let auth = net.TCPConnectAuth(_h.env.root)
    let frame = "\x00\x00\x00\x02"
    if _mode == "limit" then
      if _client_a is None then
        let data: String val = frame + "a\x0b" + frame + "a\x02"
        _client_a = _MergeClient(this, auth, _a, data, false, "127.0.0.1")
      end
      return
    end
    if _mode == "bad-left" then
      if _client_a is None then
        _client_a =
          _MergeClient(this, auth, _a, frame + "!a", false, "127.0.0.1")
      end
      return
    end
    if _mode == "bad-right" then
      if _client_b is None then
        _client_b =
          _MergeClient(this, auth, _b, frame + "!a", false, "127.0.0.1")
      end
      return
    end
    if (_client_a is None) and
      ((_mode != "right") or (_bytes.count("\n") == 2))
    then
      let data: String val =
        match _mode
        | "empty" => ""
        | "filtered" => frame + "a\x00"
        else frame + "a\x02" + frame + "a\x00" + frame + "a\x03"
        end
      _client_a = _MergeClient(this, auth, _a, data, false, "127.0.0.1")
    end
    let lines: USize = if _units then 5 else 2 end
    if (_client_b is None) and
      ((_mode != "left") or (_bytes.count("\n") == lines))
    then
      let last = if _mode == "distinct" then "b" else "a" end
      let data: String val = frame + "a\x07" + frame + last + "\x0b"
      _client_b = _MergeClient(this, auth, _b, data, false, "127.0.0.1")
    end

  be receiver_ready() =>
    if _mode == "mismatch" then _fail("sink opened before agreement") end

  be received(bytes: String) =>
    if _stopped then return end
    _bytes = _bytes + bytes
    if _bytes.size() > 256 then _fail("excess output") else _send() end

  be receiver_closed() =>
    _closed = true
    _check()

  be finished(
    left: Bool,
    status: _Status,
    out: String,
    err: String,
    overflow: Bool)
  =>
    if left then _left = None else _right = None end
    if not _stopped then
      try
        if overflow then error end
        let code = (status as proc.Exited).exit_code()
        match _mode
        | "bad-left" | "bad-right" | "mismatch" | "bind-left" | "bind-right"
        | "limit" =>
          _h.assert_eq[I32](1, code)
          _h.assert_false(out.contains("records "))
          let reason =
            match (_mode, left)
            | ("bind-left", true) => "setup / listen failed"
            | ("bind-right", false) => "right / setup / listen failed"
            | ("limit", true) => "stage 1 / Unit payments / output limit 10"
            | ("bad-left", true) => "input / decode failed"
            | ("bad-right", false) => "right / input / decode failed"
            | ("mismatch", true) => "peer / job mismatch"
            else "peer / connection lost"
            end
          let label: String val =
            if left then "Totals / Left + Right / left / "
            else "Totals / Left + Right / "
            end
          _h.assert_eq[String](label + reason + "\n", err)
          if _mode.at("bind-") then
            _h.assert_false(out.contains("ready"))
            _h.assert_false(out.contains("listening "))
          end
          if _mode == "mismatch" then
            _h.assert_false(out.contains("listening "))
          end
        else
          if (code != 0) or (err != "") then error end
          let n: USize =
            match _mode
            | "empty" => 0
            | "filtered" => 1
            else 3
            end
          let expected = if left then n else n + 2 end
          let prefix: String val =
            if left then "listening 127.0.0.1 " + _a + "\nready\n"
            else
              "peer 127.0.0.1 " + _peer + "\nlistening 127.0.0.1 " + _b +
                "\nready right\n"
            end
          _h.assert_eq[String](
            prefix + "records " + expected.string() + "\n", out)
        end
      else
        _fail("unexpected exit " + status.string() + " " + out + err)
        return
      end
    end
    _check()

  fun ref _check() =>
    if (_left isnt None) or (_right isnt None) then return end
    if _stopped then _h.complete(false)
    elseif (_mode == "mismatch") and (not _closed) then
      _receiver.verify_unused(_h.env.root)
    elseif _closed then
      _stopped = true
      try _verify()? else _h.fail("unexpected output " + _bytes) end
      _h.complete(true)
    end

  fun _verify() ? =>
    match _mode
    | "bad-left" | "bad-right" | "mismatch" | "bind-left" | "bind-right" =>
      _h.assert_eq[String]("", _bytes)
      return
    end
    var left: USize = 0
    var right: USize = 0
    var sum: USize = 0
    let expected: String ref = String
    for line in _bytes.split("\n").values() do
      if line == "" then continue end
      (let prefix, let amount) =
        match line.split(" ")(0)?
        | "connect" =>
          left = left + 1
          if _units then
            ("connect a 1 " + left.string(), USize(1))
          elseif left == 1 then ("connect a 2 2", USize(2))
          else ("connect a 3 5", USize(3))
          end
        | "listen" =>
          if _units then
            _h.assert_true((left == 0) or (left == 2) or (left == 5))
          end
          right = right + 1
          if right == 1 then ("listen a 7 7", USize(7))
          elseif _mode == "distinct" then ("listen b 11 11", USize(11))
          else ("listen a 11 18", USize(11))
          end
        else error
        end
      sum = sum + amount
      expected.append(prefix + " listen " + sum.string() + "\n")
    end
    _h.assert_eq[String](expected.clone(), _bytes)
    if _mode == "limit" then
      _h.assert_eq[USize](10, left)
      _h.assert_eq[USize](0, right)
      return
    end
    let skip = (_mode == "empty") or (_mode == "filtered")
    let sent: USize = if _units then 5 else 2 end
    _h.assert_eq[USize](if skip then 0 else sent end, left)
    _h.assert_eq[USize](2, right)
    _h.assert_eq[USize](if skip then 18 else 23 end, sum)

  be failed(reason: String) => _fail(reason)

  fun ref _fail(reason: String) =>
    if _stopped then return end
    _stopped = true
    _h.fail(reason)
    _shutdown()
    _check()

  fun _shutdown() =>
    _receiver.shutdown()
    match _left
    | let a: proc.ProcessMonitor => a.dispose()
    end
    match _right
    | let b: proc.ProcessMonitor => b.dispose()
    end
    match _client_a
    | let a: _MergeClient => a.dispose()
    end
    match _client_b
    | let b: _MergeClient => b.dispose()
    end

  be dispose() =>
    _stopped = true
    _shutdown()
