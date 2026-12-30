use bp = "backpressure"
use files = "files"
use net = "net"
use pt = "pony_test"
use proc = "process"
use signals = "signals"
use time = "time"

type _CheckOutput is {(String): Bool} val
type _ExpectedOutput is (String | _CheckOutput)

class \nodoc\ _CapturedOutput
  let check: _CheckOutput
  embed bytes: _Transcript = _Transcript

  new create(check': _CheckOutput) => check = check'

primitive \nodoc\ _AwaitClient
primitive \nodoc\ _AwaitInput
primitive \nodoc\ _AwaitDrain

class \nodoc\ val _InputFailure
  let reason: String

  new val create(reason': String) => reason = reason'

primitive \nodoc\ _OccupiedPort
primitive \nodoc\ _WrongJob
primitive \nodoc\ _LoseConnector
primitive \nodoc\ _LosePeer
primitive \nodoc\ _LoseSink

type _ExpectedExit is
  ( USize | String | _AwaitClient | _AwaitInput | _AwaitDrain | _LoseSink
    | _WrongJob | _LosePeer | _LoseConnector | _InputFailure | _OccupiedPort )

primitive \nodoc\ _WaitPhase
  fun apply(result: _ExpectedExit): (String | None) =>
    match result
    | _AwaitClient => "setup"
    | _AwaitInput => "input"
    | _AwaitDrain => "drain"
    end

class \nodoc\ iso _TestPassthrough is pt.UnitTest
  let _case: String
  let _program: String
  let _next: ((USize, String) | None)
  let _input: String
  let _expected: _ExpectedOutput
  let _extra: (String | None)
  let _result: _ExpectedExit
  let _mode: (String | None)
  let _paired: Bool
  let _pause: U64

  new iso create(
    case_name: String,
    input: String,
    expected: _ExpectedOutput,
    result: _ExpectedExit,
    next: ((USize, String) | None) = None,
    program: String = "passthrough",
    pause: U64 = 0,
    paired: Bool = false,
    mode: (String | None) = None,
    extra: (String | None) = None)
  =>
    _extra = extra
    _mode = mode
    _paired = paired
    _case = case_name
    _program = program
    _next = next
    _input = input
    _expected = expected
    _result = result
    _pause = pause

  fun name(): String => "integration/passthrough/" + _case

  fun apply(h: pt.TestHelper) ? =>
    let bin = files.Path.dir(h.env.args(0)?)
    let path =
      files.FilePath(files.FileAuth(h.env.root), files.Path.join(bin, _program))
    let seconds: U64 =
      if (_WaitPhase(_result) isnt None) or (_pause > 0) then 45
      else 15
      end
    h.long_test(time.Nanos.from_seconds(seconds))
    let timers = time.Timers
    let probe =
      _Probe(
        h,
        path,
        _input,
        _expected,
        _result,
        _next,
        timers,
        _pause,
        _paired,
        _mode,
        _extra)
    h.dispose_when_done(probe)
    h.dispose_when_done(timers)
    // Leave five seconds for the process monitor to reap the child.
    let delay = time.Nanos.from_seconds(seconds - 5)
    timers(time.Timer(_ProbeDeadline(probe), delay))

  fun ref timed_out(h: pt.TestHelper) =>
    h.fail("probe timed out, child cleanup unverified")

class \nodoc\ iso _ProbeDeadline is time.TimerNotify
  let _probe: _Probe

  new iso create(probe: _Probe) => _probe = probe

  fun ref apply(timer: time.Timer, count: U64): Bool =>
    _probe.timeout("worker did not finish")
    false

  fun ref cancel(timer: time.Timer) =>
    _probe.timeout("probe timer cancelled")

class \nodoc\ iso _ResumeInput is time.TimerNotify
  let _probe: _Probe

  new iso create(probe: _Probe) => _probe = probe

  fun ref apply(timer: time.Timer, count: U64): Bool =>
    _probe.resume_input()
    false

primitive \nodoc\ _Running
primitive \nodoc\ _Stopping
primitive \nodoc\ _Done

actor \nodoc\ _Probe is
  (net.TCPConnectionActor & net.ClientLifecycleEventReceiver)
  let _h: pt.TestHelper
  let _input: String
  let _expected: (String | _CapturedOutput)
  let _result: _ExpectedExit
  let _path: files.FilePath
  let _receiver: _Receiver
  let _timers: time.Timers
  let _mode: (String | None)
  let _paired: Bool
  var _peer: (proc.ProcessMonitor | None) = None
  var _second: (_ExtraReceiver | None) = None
  var _second_port: String = ""
  var _second_ready: Bool = false
  var _second_closed: Bool = false
  var _announcement: String = ""
  var _status_port: String = ""
  var _listener_status: String = ""
  var _pending_port: String = ""
  var _pending_input: String = ""
  var _checks: (_StatusChecks | None) = None
  var _checking: Bool = false
  var _updated: (_StatusChecks | None) = None
  var _port: U16 = 0
  var _pause: U64
  var _paused: Bool = false
  var _receiver_closed: Bool = false
  var _launch: U64 = 0
  var _child: (proc.ProcessMonitor | None) = None
  var _socket: net.TCPConnection = net.TCPConnection.none()
  var _address: String = ""
  var _connected: Bool = false
  var _ready: Bool = false
  var _receiver_ready: Bool = false
  var _started: Bool = false
  var _sent: Bool = false
  var _closed: Bool = false
  var _state: (_Running | _Stopping | _Done) = _Running
  var _received: USize = 0
  var _next: ((USize, String) | None)

  new create(
    h: pt.TestHelper,
    path: files.FilePath,
    input: String,
    expected: _ExpectedOutput,
    result: _ExpectedExit,
    next: ((USize, String) | None),
    timers: time.Timers,
    pause: U64,
    paired: Bool,
    mode: (String | None),
    extra: (String | None))
  =>
    _h = h
    _mode = mode
    _paired = paired
    _timers = timers
    _pause = pause
    _next = next
    _input = input
    _result = result
    _expected =
      match \exhaustive\ expected
      | let check: _CheckOutput => _CapturedOutput(check)
      | let text: String => text
      end
    _path = path
    let auth = net.TCPListenAuth(h.env.root)
    _receiver = _Receiver(this, auth, result is _AwaitDrain)
    match extra
    | let bytes: String => _second = _ExtraReceiver(this, auth, bytes)
    end

  be listened(port: U16) =>
    if _state isnt _Running then return end
    _port = port
    _launch_ready()

  be extra_listened(port: U16) =>
    _second_port = port.string()
    _launch_ready()

  be extra_ready() =>
    _second_ready = true
    _start()

  be extra_closed() =>
    _second_closed = true
    _complete()

  fun _word_count(): Bool => files.Path.base(_path.path) == "word_count"

  fun _windows(): Bool => files.Path.base(_path.path) == "alerts_windowed"

  fun _status_enabled(): Bool =>
    match _mode
    | "status" | "count-status" => true
    else false
    end

  fun ref _launch_ready() =>
    if (_state isnt _Running) or (_port == 0) then return end
    if (_second isnt None) and (_second_port == "") then return end
    let port = _port
    let extra = _second_port
    _launch = time.Time.nanos()
    if _result is _OccupiedPort then
      let args: Array[String] val =
        [ _path.path; port.string(); "listen"; port.string()
          "--ponymaxthreads=2" ]
      _child = _launch_child(this, args)
    elseif _paired then
      let args = _peer_args(port.string(), "listen", "0")
      _peer = _launch_child(_ListenerCapture(this), args)
    elseif _status_enabled() then
      let args: Array[String] val =
        match _mode
        | "count-status" =>
          [ _path.path; port.string(); "count"; "status"; "0"
            "--ponymaxthreads=2" ]
        else [_path.path; port.string(); "status"; "0"; "--ponymaxthreads=2"]
        end
      _child = _launch_child(this, args)
    elseif _second isnt None then
      let args: Array[String] val =
        [_path.path; port.string(); extra; "--ponymaxthreads=2"]
      _child = _launch_child(this, args)
    else
      let args: Array[String] val =
        match _mode
        | let mode: String =>
          [_path.path; port.string(); mode; "--ponymaxthreads=2"]
        else
          [_path.path; port.string(); "--ponymaxthreads=2"]
        end
      _child = _launch_child(this, args)
    end

  be peer_address(prefix: String) =>
    if (_state isnt _Running) or (_announcement != "") then return end
    if not prefix.contains("\n") then return end
    try
      var address = prefix
      if _status_enabled() then
        (_listener_status, address) = _StatusAddress(prefix)?
        if not address.contains("\n") then return end
      end
      let line = address.trim(0, address.find("\n")?.usize())
      let marker = "peer 127.0.0.1 "
      if not line.at(marker) then error end
      let port = line.trim(marker.size())
      if (port.u16()? == 0) or (port.u16()?.string() != port) then error end
      let offset = prefix.size() - address.size()
      _announcement = prefix.trim(0, offset + line.size() + 1)
      if _status_enabled() then
        _pending_port = port
        let waiting = _StatusChecks.waiting(_listener_status, _word_count())
        _checks = waiting
        if not waiting.start_next(this, _h.env.root) then error end
        return
      end
      let sink =
        if _result is _WrongJob then
          if _port == 1 then "2" else "1" end
        else
          _port.string()
        end
      let args = _peer_args(sink, "connect", port)
      _child = _launch_child(this, args)
    else
      _fail("invalid peer address")
    end

  fun _peer_args(sink: String, role: String, port: String): Array[String] val =>
    if _status_enabled() then
      return [_path.path; sink; role; port; "status"; "0"; "--ponymaxthreads=2"]
    end
    let option = if _second isnt None then _second_port else _mode end
    match option
    | let value: String =>
      [_path.path; sink; value; role; port; "--ponymaxthreads=2"]
    else [_path.path; sink; role; port; "--ponymaxthreads=2"]
    end

  fun ref _launch_child(observer: _Observer, args: Array[String] val)
    : (proc.ProcessMonitor | None)
  =>
    let started =
      proc.StartProcess(
        proc.StartProcessAuth(_h.env.root),
        bp.ApplyReleaseBackpressureAuth(_h.env.root),
        _Capture(observer where lines = if _status_enabled() then 3 else 2 end),
        _path,
        args,
        [])
    match \exhaustive\ started
    | let child: proc.ProcessMonitor =>
      child.done_writing()
      child
    | let err: proc.ProcessError => _fail(err.string())
    end

  fun _label(): String =>
    match files.Path.base(_path.path)
    | "multi_worker_forwarding" => "Multiworker Forwarding / Input / "
    | "multi_partition_detector" => "multi_partition_detector / Detector / "
    | "two_sinks" => "Votes / Input / "
    | "word_count" => "Word Count / Input / "
    | "alphabet" => "Alphabet / Input / "
    | "alerts_stateless" | "alerts_windowed" => "Alerts / Transactions / "
    | "alerts_local_aggregations" => "Pairs / Input / "
    | "alerts_stateful" => "Totals / Transactions / "
    | "typed" => "Typed / Input / "
    | "short_frames" => "ShortFrames / Input / "
    else "Passthrough / Input / "
    end

  fun _check_signal(killed: proc.Signaled) =>
    let signal = killed.signal()
    _h.assert_true((signal == signals.Sig.term()) or
      (signal == signals.Sig.kill()))

  be listener_finished(
    status: _Status,
    out: String,
    err: String,
    overflow: Bool)
  =>
    _peer = None
    if _state is _Done then return end
    if _state is _Stopping then
      _stopping(status)
      return
    end
    _h.assert_false(overflow)
    let label = _label()
    match (_result, status)
    | (let count: USize, let exit: proc.Exited) =>
      _h.assert_eq[I32](0, exit.exit_code())
      let expected: String val =
        _announcement + "records " + count.string() + "\n"
      _CheckStream(_h, "stdout", expected, out)
      _CheckStream(_h, "stderr", "", err)
    | (_LosePeer, let killed: proc.Signaled) =>
      _check_signal(killed)
      _CheckStream(_h, "stdout", _announcement, out)
    | (let failure: (_LoseSink | _WrongJob | _LoseConnector | String
          | _InputFailure),
        let exit: proc.Exited) =>
      _h.assert_eq[I32](1, exit.exit_code())
      let expected =
        match \exhaustive\ failure
        | _LoseSink => "output / sink closed"
        | _WrongJob | _LoseConnector | let _: _InputFailure =>
          "peer / connection lost"
        | let message: String => message
        end
      _CheckStream(_h, "stdout", _announcement, out)
      _CheckStream(_h, "stderr", label + expected + "\n", err)
    else
      _fail("unexpected peer exit " + status.string())
      return
    end
    if _announcement == "" then _fail("missing peer address")
    else _complete()
    end

  be output(prefix: String) =>
    if _state isnt _Running then return end
    if _result is _OccupiedPort then
      _fail("peer started on an occupied port")
      return
    end
    if _result is _WrongJob then
      _fail("input opened before job agreement")
      return
    end
    if _address == "" then
      if not prefix.contains("\n") then return end
      try
        var address = prefix
        if _status_enabled() then
          (_status_port, address) = _StatusAddress(prefix)?
          if not address.contains("\n") then return end
        end
        let line = address.trim(0, address.find("\n")?.usize())
        let marker = "listening 127.0.0.1 "
        if not line.at(marker) then error end
        let port = line.trim(marker.size())
        if (port.u16()? == 0) or (port.u16()?.string() != port) then error end
        let offset = prefix.size() - address.size()
        _address = prefix.trim(0, offset + line.size() + 1)
        if _result is _AwaitClient then return end
        if _status_enabled() then
          _pending_input = port
          let checks =
            if _windows() then _StatusChecks.window(_status_port, 0)
            else
              _StatusChecks.before_input(_status_port, _paired, _word_count())
            end
          _checks = checks
          if not checks.start_next(this, _h.env.root) then error end
          return
        end
        _open_input(port)
      else
        _fail("invalid listener address")
        return
      end
    end
    if prefix.at(_address + "ready\n") then
      _ready = true
      _start()
    end

  fun ref _open_input(port: String) =>
    _socket =
      net.TCPConnection.client(
        net.TCPConnectAuth(_h.env.root), "127.0.0.1", port, "", this, this)

  fun ref _connection(): net.TCPConnection => _socket

  fun ref _on_connected() =>
    _connected = true
    _start()

  fun ref _on_connection_failure(reason: net.ConnectionFailureReason) =>
    _fail("could not connect to worker")

  be receiver_ready() =>
    if _result is _OccupiedPort then
      _fail("sink opened despite occupied peer port")
      return
    elseif _result is _WrongJob then
      _fail("sink opened before job agreement")
      return
    end
    _receiver_ready = true
    _start()

  be status_received() =>
    if _state isnt _Running then return end
    if (_pending_port != "") or (_pending_input != "") then
      match _checks
      | let waiting: _StatusChecks =>
        if waiting.start_next(this, _h.env.root) then return end
        _checks = None
      else
        _fail("missing startup status checks")
        return
      end
    end
    if _pending_port != "" then
      let args = _peer_args(_port.string(), "connect", _pending_port)
      _pending_port = ""
      _child = _launch_child(this, args)
    elseif _pending_input != "" then
      _open_input(_pending_input = "")
    else
      _checking = false
      if _started then _continue() else _start() end
    end

  fun ref _start() =>
    if not _receiver_ready then return end
    if (_second isnt None) and (not _second_ready) then return end
    if _state isnt _Running then return end
    if _started or (not _connected) or (not _ready) then return end
    if _status_enabled() then
      if _checking then return end
      let checks =
        match _checks
        | let existing: _StatusChecks => existing
        else
          let words = _word_count()
          if words then
            _updated =
              _StatusChecks.updated(_status_port, _listener_status, _paired)
          end
          let pending =
            if _windows() then _StatusChecks.window(_status_port, 0, true)
            else _StatusChecks(_status_port, _listener_status, _paired, words)
            end
          _checks = pending
          pending
        end
      _checking = checks.start_next(this, _h.env.root)
      if _checking then return end
    end
    _started = true
    if _result is _LosePeer then
      match _peer
      | let peer: proc.ProcessMonitor => peer.dispose()
      else _fail("missing peer")
      end
      return
    end
    if _result is _LoseSink then
      match _second
      | let second: _ExtraReceiver => second.dispose()
      else _receiver.shutdown()
      end
      return
    end
    if _input.size() == 0 then
      _socket.close()
      return
    end
    _write(_input)

  fun ref _write(input: String) =>
    _sent = false
    match _socket.send(input)
    | net.SendAccepted =>
      if (_next is None) and (_result isnt _AwaitInput) then _socket.close() end
    else _fail("client could not queue input")
    end

  fun ref _on_sent(token: net.SendToken) =>
    _sent = true
    if _next isnt None then _continue() end

  be _continue() =>
    if (_state isnt _Running) or (not _sent) or _closed then return end
    if _paused then return end
    match _next
    | (let after: USize, let input: String) if _received == after =>
      if _pause > 0 then
        _paused = true
        _timers(time.Timer(_ResumeInput(this), time.Nanos.from_seconds(_pause)))
        return
      end
      match _updated
      | let checks: _StatusChecks =>
        if _checking then return end
        _checking = checks.start_next(this, _h.env.root)
        if _checking then return end
        _updated = None
      end
      _next = None
      _write(input)
    end

  be resume_input() =>
    _paused = false
    _pause = 0
    _continue()

  fun ref _on_send_failed(token: net.SendToken) => _fail("input write failed")

  fun ref _on_received(data: Array[U8] iso): net.ReadAction =>
    _fail("worker wrote to its input socket")
    net.KeepReading

  be received(bytes: String) =>
    if _state isnt _Running then return end
    let offset = _received
    _received = _received + bytes.size()
    match \exhaustive\ _expected
    | let expected: String =>
      if not expected.at(bytes, offset.isize()) then
        _fail("wrong response at offset " + offset.string())
      end
      if (_result is _LoseConnector) and (_received == expected.size()) then
        match _child
        | let child: proc.ProcessMonitor => child.dispose()
        else _fail("missing connector")
        end
      end
    | let capture: _CapturedOutput =>
      capture.bytes.append(bytes)
      if capture.bytes.overflow() then _fail("output exceeds 4096 bytes") end
    end
    match _next
    | (let after: USize, _) =>
      if _received > after then _fail("response before second write") end
      if _received == after then _continue() end
    end

  be receiver_closed() =>
    _receiver_closed = true
    _complete()

  fun _early(): Bool =>
    (time.Time.nanos() - _launch) < time.Nanos.from_millis(29_900)

  fun ref _on_closed() =>
    if (_result is _AwaitInput) and _early() then
      _fail("connection closed before the worker deadline")
      return
    end
    if (_next isnt None) or ((_input.size() > 0) and (not _sent)) then
      _fail("connection closed before input write completed")
      return
    end
    _closed = true
    _complete()

  be finished(status: _Status, out: String, err: String, overflow: Bool) =>
    _child = None
    if _state is _Done then return end
    if _state is _Stopping then
      _stopping(status)
      return
    end
    match status
    | let err': proc.ProcessError if err'.error_type is proc.WaitpidError =>
      _h.fail("child cleanup unverified")
    end
    match status
    | let killed: proc.Signaled if _result is _LoseConnector =>
      _check_signal(killed)
      _h.assert_false(overflow)
      _CheckStream(_h, "stdout", _address + "ready\n", out)
      _CheckStream(_h, "stderr", "", err)
      _complete()
    | let exit: proc.Exited =>
      let prefix: String val = _address + "ready\n"
      _h.assert_false(overflow)
      let label = _label()
      match _WaitPhase(_result)
      | let phase: String =>
        _h.assert_true(_address != "")
        _h.assert_false(_early(), "worker deadline fired early")
        _h.assert_eq[I32](1, exit.exit_code())
        let expected: String val = label + phase + " / deadline exceeded\n"
        _CheckStream(_h, "stderr", expected, err)
        if _result is _AwaitDrain then _receiver.release() end
      end
      match \exhaustive\ _result
      | _AwaitClient =>
        _CheckStream(_h, "stdout", _address, out)
        _closed = true
        _complete()
        return
      | _AwaitInput | _AwaitDrain => _CheckStream(_h, "stdout", prefix, out)
      | let count: USize =>
        _h.assert_eq[I32](0, exit.exit_code())
        let expected: String val = prefix + "records " + count.string() + "\n"
        _CheckStream(_h, "stdout", expected, out)
        _CheckStream(_h, "stderr", "", err)
      | _WrongJob | _OccupiedPort =>
        _h.assert_eq[I32](1, exit.exit_code())
        _CheckStream(_h, "stdout", "", out)
        let reason =
          if _result is _WrongJob then "peer / job mismatch"
          else "peer / listen failed"
          end
        _CheckStream(_h, "stderr", label + reason + "\n", err)
        _closed = true
        _complete()
        return
      | let input: _InputFailure =>
        _h.assert_eq[I32](1, exit.exit_code())
        _CheckStream(_h, "stdout", prefix, out)
        _CheckStream(_h, "stderr", label + input.reason + "\n", err)
      | _LoseConnector => _fail("connector exited before interruption")
      | _LosePeer | _LoseSink =>
        _h.assert_eq[I32](1, exit.exit_code())
        _CheckStream(_h, "stdout", prefix, out)
        let why =
          if _paired then "peer / connection lost"
          elseif _second isnt None then "sink 2 / output / sink closed"
          else "output / sink closed"
          end
        _CheckStream(_h, "stderr", label + why + "\n", err)
      | let failure: String =>
        _h.assert_eq[I32](1, exit.exit_code())
        _CheckStream(_h, "stdout", prefix, out)
        let why = if _paired then "peer / connection lost" else failure end
        _CheckStream(_h, "stderr", label + why + "\n", err)
      end
      if not _started then _fail("missing handshake") else _complete() end
    else
      _fail(status.string())
    end

  fun ref _complete() =>
    if (_child isnt None) or (_peer isnt None) or (not _closed) or
      (_state isnt _Running)
    then
      return
    end
    if (_second isnt None) and (not _second_closed) then return end
    if _receiver_closed then
      _state = _Done
      match \exhaustive\ _expected
      | let expected: String => _h.assert_eq[USize](expected.size(), _received)
      | let capture: _CapturedOutput =>
        _h.assert_true(capture.check(capture.bytes.string()))
      end
      _h.complete(true)
    elseif (_result is _WrongJob) or (_result is _OccupiedPort) then
      _receiver.verify_unused(_h.env.root)
    end

  be failed(reason: String) => _fail(reason)

  be timeout(reason: String) => _fail(reason)

  fun ref _fail(reason: String) =>
    if _state isnt _Running then return end
    _h.fail(reason)
    _state = _Stopping
    _stop_children()
    _stopping()

  fun ref _stopping(status: (_Status | None) = None) =>
    match status
    | let err: proc.ProcessError if err.error_type is proc.WaitpidError =>
      _h.fail("child cleanup unverified")
    end
    if (_child is None) and (_peer is None) then
      _state = _Done
      _h.complete(false)
    end

  fun _stop_children() =>
    match _child
    | let child: proc.ProcessMonitor => child.dispose()
    end
    match _peer
    | let peer: proc.ProcessMonitor => peer.dispose()
    end

  be dispose() =>
    match _second
    | let second: _ExtraReceiver => second.dispose()
    end
    _receiver.shutdown()
    _state = _Done
    _stop_children()
    if (_address != "") and (_result isnt _AwaitClient) then
      _socket.hard_close()
    end
