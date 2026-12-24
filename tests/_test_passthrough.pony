use bp = "backpressure"
use files = "files"
use net = "net"
use pt = "pony_test"
use proc = "process"
use time = "time"

primitive \nodoc\ _AwaitClient
primitive \nodoc\ _AwaitInput
primitive \nodoc\ _AwaitDrain
primitive \nodoc\ _LoseSink

type _ExpectedExit is
  (USize | String | _AwaitClient | _AwaitInput | _AwaitDrain | _LoseSink)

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
  let _expected: String
  let _result: _ExpectedExit
  let _pause: U64

  new iso create(
    case_name: String,
    input: String,
    expected: String,
    result: _ExpectedExit,
    next: ((USize, String) | None) = None,
    program: String = "passthrough",
    pause: U64 = 0)
  =>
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
      _Probe(h, path, _input, _expected, _result, _next, timers, _pause)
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
  let _expected: String
  let _result: _ExpectedExit
  let _path: files.FilePath
  let _receiver: _Receiver
  let _timers: time.Timers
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
    expected: String,
    result: _ExpectedExit,
    next: ((USize, String) | None),
    timers: time.Timers,
    pause: U64)
  =>
    _h = h
    _timers = timers
    _pause = pause
    _next = next
    _input = input
    _expected = expected
    _result = result
    _path = path
    _receiver =
      _Receiver(this, net.TCPListenAuth(h.env.root), result is _AwaitDrain)

  be listened(port: U16) =>
    if _state isnt _Running then return end
    _launch = time.Time.nanos()
    let args: Array[String] val =
      [_path.path; port.string(); "--ponymaxthreads=2"]
    let started =
      proc.StartProcess(
        proc.StartProcessAuth(_h.env.root),
        bp.ApplyReleaseBackpressureAuth(_h.env.root),
        _Capture(this),
        _path,
        args,
        [])
    match \exhaustive\ started
    | let child: proc.ProcessMonitor =>
      _child = child
      child.done_writing()
    | let err: proc.ProcessError => _fail(err.string())
    end

  be output(prefix: String) =>
    if _state isnt _Running then return end
    if _address == "" then
      if not prefix.contains("\n") then return end
      try
        let line = prefix.trim(0, prefix.find("\n")?.usize())
        let marker = "listening 127.0.0.1 "
        if not line.at(marker) then error end
        let port = line.trim(marker.size())
        if (port.u16()? == 0) or (port.u16()?.string() != port) then error end
        _address = line + "\n"
        if _result is _AwaitClient then return end
        _socket =
          net.TCPConnection.client(
            net.TCPConnectAuth(_h.env.root),
            "127.0.0.1",
            port,
            "",
            this,
            this)
      else
        _fail("invalid listener address")
        return
      end
    end
    if prefix.at(_address + "ready\n") then
      _ready = true
      _start()
    end

  fun ref _connection(): net.TCPConnection => _socket

  fun ref _on_connected() =>
    _connected = true
    _start()

  fun ref _on_connection_failure(reason: net.ConnectionFailureReason) =>
    _fail("could not connect to worker")

  be receiver_ready() =>
    _receiver_ready = true
    _start()

  fun ref _start() =>
    if not _receiver_ready then return end
    if _state isnt _Running then return end
    if _started or (not _connected) or (not _ready) then return end
    _started = true
    if _result is _LoseSink then
      _receiver.shutdown()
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
    if not _expected.at(bytes, _received.isize()) then
      _fail("wrong response at offset " + _received.string())
    end
    _received = _received + bytes.size()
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
    match status
    | let err': proc.ProcessError if err'.error_type is proc.WaitpidError =>
      _h.fail("child cleanup unverified")
    end
    if _state is _Stopping then
      _state = _Done
      _h.complete(false)
      return
    end
    match status
    | let exit: proc.Exited =>
      let prefix: String val = _address + "ready\n"
      _h.assert_false(overflow)
      let label =
        match files.Path.base(_path.path)
        | "word_count" => "Word Count / Input / "
        | "alphabet" => "Alphabet / Input / "
        | "typed" => "Typed / Input / "
        | "short_frames" => "ShortFrames / Input / "
        else "Passthrough / Input / "
        end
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
      | _LoseSink =>
        _h.assert_eq[I32](1, exit.exit_code())
        _CheckStream(_h, "stdout", prefix, out)
        _CheckStream(_h, "stderr", label + "output / sink closed\n", err)
      | let failure: String =>
        _h.assert_eq[I32](1, exit.exit_code())
        _CheckStream(_h, "stdout", prefix, out)
        _CheckStream(_h, "stderr", label + failure + "\n", err)
      end
      if not _started then _fail("missing handshake") else _complete() end
    else
      _fail(status.string())
    end

  fun ref _complete() =>
    if (_child is None) and _closed and _receiver_closed and
      (_state is _Running)
    then
      _state = _Done
      _h.assert_eq[USize](_expected.size(), _received)
      _h.complete(true)
    end

  be failed(reason: String) => _fail(reason)

  be timeout(reason: String) => _fail(reason)

  fun ref _fail(reason: String) =>
    if _state isnt _Running then return end
    _h.fail(reason)
    match _child
    | let child: proc.ProcessMonitor =>
      _state = _Stopping
      child.dispose()
    else
      _state = _Done
      _h.complete(false)
    end

  be dispose() =>
    _receiver.shutdown()
    _state = _Done
    match _child
    | let child: proc.ProcessMonitor => child.dispose()
    end
    if (_address != "") and (_result isnt _AwaitClient) then
      _socket.hard_close()
    end
