use bp = "backpressure"
use buffered = "buffered"
use files = "files"
use f = "../fitzroy"
use net = "net"
use pt = "pony_test"
use proc = "process"
use time = "time"

class \nodoc\ _SharedTotal
  var count: USize = 0

primitive \nodoc\ _SharedCount
  fun apply(env: Env, port: U16, mode: String, extra: U16) =>
    // Keep the receiver port reserved on .1 while an input uses it on .2.
    let a: U16 = if (mode == "left") or (mode == "bind") then port else 0 end
    let b: U16 =
      if mode == "conflict" then extra
      elseif (mode == "right") or (mode == "bind") then port
      else 0
      end
    let host = if mode == "bind" then "127.0.0.1" else "127.0.0.2" end
    let config = f.TCPSourceConfig[String].u32_be(_SharedWire, "127.0.0.2", a)
    let left = f.Fitzroy.source[String]("A", config).key_by(_SharedWire)
    let short = f.TCPSourceConfig[String].framed(_ShortWire, host, b)
    let name = if mode.at("status") then "A" else "B" end
    let right = f.Fitzroy.source[String](name, short).key_by(_SharedWire)
    let output = f.TCPSinkConfig[String](_SharedEncode, "127.0.0.1", port)
    let totals = left.merge[String](right).to[String, _SharedTotal](_AddOne, 3)
    let app =
      if mode == "filter" then totals.to[String](_SkipFirst, 1).to_sink(output)
      elseif mode == "outputs" then
        let first = f.TCPSinkConfig[String](_SparseEncode, "127.0.0.1", port)
        let second = f.TCPSinkConfig[String](_Marked, "127.0.0.1", extra)
        totals.to_sinks(first, [second])
      else totals.to_sink(output)
      end
    if mode == "conflict" then
      f.Fitzroy.build_merged_application_with_status(env, "Counts", app, extra)
    elseif mode.at("status") then
      f.Fitzroy.build_merged_application_with_status(env, "Counts", app, 0)
    else
      f.Fitzroy.build_merged_application(env, "Counts", app, None)
    end

primitive \nodoc\ _SkipFirst
  fun name(): String => "Skip first"

  fun apply(input: String): Iterator[String] =>
    let results = Array[String]
    if input != "c1" then results.push(input) end
    results.values()

primitive \nodoc\ _SharedWire
  fun decode(bytes: Array[U8] val): String => String.from_array(bytes)
  fun apply(input: String): String => input

primitive \nodoc\ _ShortWire
  fun header_length(): USize => 1

  fun payload_length(header: Array[U8] iso): USize ? => header(0)?.usize()

  fun decode(bytes: Array[U8] val): String ? =>
    if bytes(0)? == '!' then error end
    String.from_array(bytes)

primitive \nodoc\ _AddOne
  fun name(): String => "Add"
  fun initial_state(): _SharedTotal => _SharedTotal

  fun apply(input: String, total: _SharedTotal): String =>
    total.count = total.count + 1
    input + total.count.string()

primitive \nodoc\ _SharedEncode
  fun apply(input: String, writer: buffered.Writer): Array[ByteSeq] val =>
    [input]

primitive \nodoc\ _SparseEncode
  fun apply(input: String, writer: buffered.Writer): Array[ByteSeq] val =>
    if input == "c1" then [] else [input] end

primitive \nodoc\ _Marked
  fun apply(input: String, writer: buffered.Writer): Array[ByteSeq] val =>
    [input; "!"]

class \nodoc\ iso _TestMergeSockets is pt.UnitTest
  let _mode: String

  new iso create(mode: String) => _mode = mode

  fun name(): String => "integration/merge/" + _mode

  fun apply(h: pt.TestHelper) ? =>
    let path = files.FilePath(files.FileAuth(h.env.root), h.env.args(0)?)
    let limit: U64 =
      if (_mode == "partial") or (_mode == "missing") then 45 else 15 end
    h.long_test(time.Nanos.from_seconds(limit))
    let probe = _SocketMerge(h, path, _mode)
    h.dispose_when_done(probe)
    let timers = time.Timers
    h.dispose_when_done(timers)
    let delay = time.Nanos.from_seconds(limit - 5)
    timers(time.Timer(_MergeDeadline(probe), delay))

class \nodoc\ iso _MergeDeadline is time.TimerNotify
  let _probe: _SocketMerge

  new iso create(probe: _SocketMerge) => _probe = probe

  fun ref apply(timer: time.Timer, count: U64): Bool =>
    _probe.failed("timeout")
    false

actor \nodoc\ _MergeClient is
  (net.TCPConnectionActor & net.ClientLifecycleEventReceiver)
  let _owner: _MergeClientOwner
  let _data: String
  let _hold: Bool
  var _socket: net.TCPConnection = net.TCPConnection.none()

  new create(
    owner: _MergeClientOwner,
    auth: net.TCPConnectAuth,
    port: String,
    data: String,
    hold: Bool,
    host: String = "127.0.0.2")
  =>
    _owner = owner
    _data = data
    _hold = hold
    _socket = net.TCPConnection.client(auth, host, port, "", this, this)

  fun ref _connection(): net.TCPConnection => _socket

  fun ref _on_connected() =>
    if _data.size() == 0 then
      _socket.close()
      return
    end
    match _socket.send(_data)
    | net.SendAccepted => if not _hold then _socket.close() end
    else _owner.failed("cannot queue frames")
    end

  be close() => _socket.close()

  be finish() =>
    match _socket.send("a")
    | net.SendAccepted => _socket.close()
    else _owner.failed("cannot finish frame")
    end

  fun ref _on_connection_failure(reason: net.ConnectionFailureReason) =>
    _owner.failed("connection failed")

  fun ref _on_send_failed(token: net.SendToken) => _owner.failed("send failed")

  fun ref _on_received(data: Array[U8] iso): net.ReadAction =>
    _owner.failed("unexpected data")
    net.KeepReading

actor \nodoc\ _SocketMerge is (_ReceiverOwner & _Observer)
  let _h: pt.TestHelper
  let _path: files.FilePath
  let _mode: String
  let _receiver: _Receiver
  var _child: (proc.ProcessMonitor | None) = None
  var _first: (_MergeClient | None) = None
  var _second: (_MergeClient | None) = None
  var _status: String = ""
  var _initial: String = ""
  var _checks: (_StatusChecks | None) = None
  var _other: String = ""
  var _reserved: String = ""
  var _extra: (_ExtraReceiver | None) = None
  var _extra_closed: Bool = false
  var _accepted: Bool = false
  var _listening: Bool = false
  var _got: String = ""
  var _closed: Bool = false
  var _stopped: Bool = false
  var _start: U64 = 0

  new create(h: pt.TestHelper, path: files.FilePath, mode: String) =>
    _h = h
    _path = path
    _mode = mode
    let keep = (mode == "bind") or (mode == "left") or (mode == "right")
    _receiver = _Receiver(this, net.TCPListenAuth(h.env.root), false, keep)

  be listened(port: U16) =>
    if _stopped then return end
    _reserved = port.string()
    if _mode == "outputs" then
      _extra =
        _ExtraReceiver(this, net.TCPListenAuth(_h.env.root), "c1!a1!b1!b2!a2!")
    else _launch("0")
    end

  be extra_listened(port: U16) =>
    if not _stopped then _launch(port.string()) end

  be extra_ready() => None

  be extra_closed() =>
    _extra_closed = true
    _check()

  fun ref _launch(extra: String) =>
    let args: Array[String] val =
      [ _path.path; "--fitzroy-merge"; _reserved; _mode; extra
        "--ponymaxthreads=2" ]
    _start = time.Time.nanos()
    match \exhaustive\ proc.StartProcess(
      proc.StartProcessAuth(_h.env.root),
      bp.ApplyReleaseBackpressureAuth(_h.env.root),
      _Capture(this where lines = if _mode.at("status") then 3 else 2 end),
      _path,
      args,
      [])
    | let child: proc.ProcessMonitor =>
      _child = child
      child.done_writing()
    | let err: proc.ProcessError => _fail(err.string())
    end

  be output(prefix: String) =>
    if _stopped or (_first isnt None) or (prefix.count("\n") < 2) then
      return
    end
    try
      let addresses =
        if _mode.at("status") then
          if (_status != "") or (prefix.count("\n") < 3) then return end
          (let status, let rest) = _StatusAddress(prefix)?
          _status = status
          rest
        else prefix
        end
      let lines = addresses.split("\n")
      let a = _port(lines(0)?, "left")?
      let b = _port(lines(1)?, "right")?
      _h.assert_ne[String](a, b)
      if _mode.at("status") then
        _other = if _mode == "status-left" then b else a end
        _initial = if _mode == "status-left" then a else b end
        _checks = _StatusChecks.local_merge(_status, false)
        _next()
        return
      end
      if _mode == "left" then _h.assert_eq[String](_reserved, a) end
      if _mode == "right" then _h.assert_eq[String](_reserved, b) end
      if _mode == "sink" then
        _listening = true
        _close_sink()
        return
      end
      let port = if _mode == "right" then b else a end
      _other = if _mode == "right" then a else b end
      let pair = "\x00\x00\x00\x01a\x00\x00\x00\x01b"
      let frames: String val =
        if _mode == "right" then "\x01a\x01b"
        elseif (_mode == "filter") or (_mode == "outputs") then
          "\x00\x00\x00\x01c" + pair
        elseif _mode == "overlap" then pair + "\x00\x00\x00\x01"
        else pair
        end
      let hold = (_mode == "overlap") or (_mode == "decode")
      _first =
        _MergeClient(this, net.TCPConnectAuth(_h.env.root), port, frames, hold)
    else _fail("invalid listener addresses")
    end

  be status_received() => _next()

  fun ref _next() =>
    if _stopped then return end
    match _checks
    | let checks: _StatusChecks =>
      if checks.start_next(this, _h.env.root) then return end
      _checks = None
    else
      _fail("unexpected status reply")
      return
    end
    let auth = net.TCPConnectAuth(_h.env.root)
    match _first
    | let first: _MergeClient =>
      first.close()
      let data =
        if _mode == "status-left" then "\x01b\x01a"
        else "\x00\x00\x00\x01b\x00\x00\x00\x01a"
        end
      _second = _MergeClient(this, auth, _other, data, false)
    else
      let data =
        if _mode == "status-left" then "\x00\x00\x00\x01a\x00\x00\x00\x01b"
        else "\x01a\x01b"
        end
      _first = _MergeClient(this, auth, _initial, data, true)
    end

  fun _port(line: String, side: String): String ? =>
    let marker: String val = "listening " + side + " 127.0.0.2 "
    if not line.at(marker) then error end
    let port = line.trim(marker.size())
    if port.u16()? == 0 then error end
    port

  be receiver_ready() =>
    _accepted = true
    _close_sink()

  fun _close_sink() =>
    if _accepted and _listening then _receiver.shutdown() end

  be received(bytes: String) =>
    if _stopped then return end
    _got = _got + bytes
    if (_mode == "overlap") and (_got.size() == 8) then
      match _first
      | let client: _MergeClient => client.finish()
      end
    elseif _got.size() > 10 then
      _fail("extra bytes")
      return
    end
    if (_second is None) and (_got.size() >= 4) then
      _h.assert_eq[String]("a1b1", _got)
      if _mode.at("status") then
        _checks = _StatusChecks.local_merge(_status, true)
        _next()
        return
      end
      if _mode == "missing" then return end
      let frames =
        if (_mode == "partial") or (_mode == "truncated") then "\x01"
        elseif _mode == "decode" then "\x01!"
        elseif _mode == "right" then "\x00\x00\x00\x01b\x00\x00\x00\x01a"
        else "\x01b\x01a"
        end
      _start = time.Time.nanos()
      _second =
        _MergeClient(
          this,
          net.TCPConnectAuth(_h.env.root),
          _other,
          frames,
          _mode == "partial")
    end

  be receiver_closed() =>
    _closed = true
    _check()

  be finished(status: _Status, out: String, err: String, overflow: Bool) =>
    _child = None
    if _stopped then
      _h.complete(false)
      return
    end
    _h.assert_false(overflow)
    match status
    | let exit: proc.Exited =>
      if (_mode == "bind") or (_mode == "sink") then
        _h.assert_eq[I32](1, exit.exit_code())
        let reason =
          if _mode == "bind" then
            _h.assert_eq[String]("", out)
            "right / setup / listen failed"
          else "output / sink closed"
          end
        _h.assert_eq[String]("Counts / A + B / " + reason + "\n", err)
        _h.assert_false(out.contains("records "))
      elseif _mode == "missing" then
        _h.assert_eq[I32](1, exit.exit_code())
        _check_deadline()
        _h.assert_eq[String](
          "Counts / A + B / setup / deadline exceeded\n", err)
        _h.assert_false(out.contains("records "))
      elseif _mode == "decode" then
        _h.assert_eq[I32](1, exit.exit_code())
        _h.assert_eq[String](
          "Counts / A + B / right / input / decode failed\n", err)
        _h.assert_false(out.contains("records "))
      elseif (_mode == "partial") or (_mode == "truncated") then
        _h.assert_eq[I32](1, exit.exit_code())
        let reason =
          if _mode == "partial" then
            _check_deadline()
            "deadline exceeded"
          else "truncated frame"
          end
        _h.assert_eq[String](
          "Counts / A + B / right / input / " + reason + "\n", err)
        _h.assert_false(out.contains("records "))
      else
        _h.assert_eq[I32](0, exit.exit_code())
        _h.assert_eq[String]("", err)
        let count =
          match _mode
          | "overlap" | "filter" | "outputs" => "5"
          else "4"
          end
        _h.assert_true(out.contains("records " + count + "\n"))
      end
      _check()
    else _fail(status.string())
    end

  fun _check_deadline() =>
    _h.assert_true((time.Time.nanos() - _start) >= time.Nanos.from_seconds(29))

  fun ref _check() =>
    if (_extra isnt None) and (not _extra_closed) then return end
    if _stopped or (not _closed) or (_child isnt None) then return end
    _stopped = true
    let expected =
      if (_mode == "bind") or (_mode == "sink") then ""
      elseif (_mode == "left") or (_mode == "right") or (_mode == "filter") then
        "a1b1b2a2"
      elseif (_mode == "outputs") or (_mode.at("status")) then "a1b1b2a2"
      elseif _mode == "overlap" then "a1b1b2a2a3"
      else "a1b1"
      end
    _h.assert_eq[String](expected, _got)
    _h.complete(true)

  be failed(reason: String) => _fail(reason)

  fun ref _fail(reason: String) =>
    if _stopped then return end
    _stopped = true
    _h.fail(reason)
    match _child
    | let child: proc.ProcessMonitor => child.dispose()
    else _h.complete(false)
    end

  be dispose() =>
    _stopped = true
    _receiver.shutdown()
    match _extra
    | let receiver: _ExtraReceiver => receiver.dispose()
    end
    match _child
    | let child: proc.ProcessMonitor => child.dispose()
    end
    match _first
    | let client: _MergeClient => client.dispose()
    end
    match _second
    | let client: _MergeClient => client.dispose()
    end
