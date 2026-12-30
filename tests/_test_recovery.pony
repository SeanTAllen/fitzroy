use coll = "collections"
use bp = "backpressure"
use buffered = "buffered"
use files = "files"
use fmt = "format"
use m = "msgpack"
use net = "net"
use proc = "process"
use pt = "pony_test"
use time = "time"

primitive \nodoc\ _RecoveryTests
  fun apply(test: pt.PonyTest) =>
    test(_TestCrashAndResume(_CrashCase.words()))
    test(_TestCrashAndResume(_CrashCase.window("sliding")))
    test(_TestCrashAndResume(_CrashCase.window("tumbling")))
    test(_TestCrashAndResume(_CrashCase.window("count")))
    test(_TestCrashAndResume(_CrashCase.window("ephemeral")))
    for mode in ["sliding"; "tumbling"; "count"; "ephemeral"].values() do
      test(_TestCrashAndResume(_CrashCase.window(mode, true)))
    end
    test(_TestRecoveryUnavailable)
    test(_TestRecoveryWrongFrame)
    test(_TestRecoveryStreamMismatch)
    test(_TestRecoveryStartupFailure(false))
    test(_TestRecoveryStartupFailure(true))
    test(_TestRecoverySinkRefused)
    test(_TestRecoveryLocked)
    test(_TestReplaySenderExample)
    test(_TestReplaySenderFraming)
    test(_TestReplaySenderFraming(true))
    test(_TestReplayNoCodecLaunch)

primitive \nodoc\ _RecMsg
  fun data(frame: U64, body: String): Array[ByteSeq] val ? =>
    let out: buffered.Writer = buffered.Writer
    m.MessagePackEncoder.array(out, 4)
    m.MessagePackEncoder.uint(out, 1)
    m.MessagePackEncoder.uint(out, 2)
    m.MessagePackEncoder.uint(out, frame)
    m.MessagePackEncoder.bin(out, body)?
    _frame(out)

  fun finish(last_frame: U64): Array[ByteSeq] val =>
    let out: buffered.Writer = buffered.Writer
    m.MessagePackEncoder.array(out, 3)
    m.MessagePackEncoder.uint(out, 1)
    m.MessagePackEncoder.uint(out, 3)
    m.MessagePackEncoder.uint(out, last_frame)
    _frame(out)

  fun unavailable(earliest: U64): Array[ByteSeq] val =>
    let out: buffered.Writer = buffered.Writer
    m.MessagePackEncoder.array(out, 3)
    m.MessagePackEncoder.uint(out, 1)
    m.MessagePackEncoder.uint(out, 4)
    m.MessagePackEncoder.uint(out, earliest)
    _frame(out)

  fun _frame(body: buffered.Writer): Array[ByteSeq] val =>
    let prefix: buffered.Writer = buffered.Writer
    prefix.u32_be(body.size().u32())
    let chunks = prefix.done()
    chunks.append(body.done())
    consume chunks

  fun decode_outbound(data': Array[U8] val)
    : ((U64, String) | U64 | String)
  =>
    try
      let input = m.ZeroCopyReader
      input.append(data')
      let size = m.MessagePackZeroCopyDecoder.array(input)?
      if m.MessagePackZeroCopyDecoder.uint(input)? != 1 then
        return "bad version"
      end
      let kind = m.MessagePackZeroCopyDecoder.uint(input)?
      match (kind, size)
      | (1, 4) =>
        let pos = m.MessagePackZeroCopyDecoder.uint(input)?
        let id = m.MessagePackZeroCopyDecoder.byte_array(input)?
        if input.size() != 0 then return "trailing bytes" end
        (pos, String.from_array(id))
      | (5, 3) =>
        let pos = m.MessagePackZeroCopyDecoder.uint(input)?
        if input.size() != 0 then return "trailing bytes" end
        pos
      else "unexpected message"
      end
    else
      "decode failed"
    end

actor \nodoc\ _MultiReceiver is net.TCPListenerActor
  let _owner: _RecSinkOwner
  let _auth: net.TCPListenAuth
  var _socket: net.TCPListener = net.TCPListener.none()
  embed _collectors: Array[_MultiCollector] = Array[_MultiCollector]
  var _check: (_UnusedProbe | None) = None
  var _marker: (_Collector | None) = None
  var _next_id: USize = 0
  var _stopped: Bool = false

  new create(owner: _RecSinkOwner, auth: net.TCPListenAuth) =>
    _owner = owner
    _auth = auth
    _socket = net.TCPListener(auth, "127.0.0.1", "0", this)

  fun ref _listener(): net.TCPListener => _socket

  fun ref _on_listening() =>
    if _stopped then _socket.close()
    else _owner.sink_listened(_socket.local_address().port())
    end

  fun ref _on_listen_failure() =>
    _owner.sink_failed("multi-receiver listen failed")

  fun ref _on_accept(fd: U32): (_MultiCollector | _Collector) ? =>
    if _stopped then error end
    match _check
    | let probe: _UnusedProbe =>
      _stopped = true
      let marker = _Collector(probe, net.TCPServerAuth(_auth), fd, false)
      _marker = marker
      dispose()
      return marker
    end
    _next_id = _next_id + 1
    let c = _MultiCollector(_owner, net.TCPServerAuth(_auth), fd, _next_id)
    _collectors.push(c)
    c

  be verify_unused(root: AmbientAuth) =>
    if _stopped or (_check isnt None) then return end
    let owner = _owner
    if _collectors.size() > 0 then
      owner.sink_failed("unexpected sink connection")
    else
      _check =
        _UnusedProbe(
          root,
          _socket.local_address().port(),
          {() => owner.sink_unused_ok() },
          {(reason: String) => owner.sink_failed(reason) })
    end

  be close_unused() =>
    if _collectors.size() > 0 then
      _owner.sink_failed("unexpected sink connection")
    else
      _stopped = true
      _socket.close()
      _owner.sink_unused_ok()
    end

  be shutdown() =>
    _stopped = true
    _socket.close()
    match _marker
    | let marker: _Collector => marker.dispose()
    end
    for c in _collectors.values() do c.dispose() end
    _collectors.clear()

actor \nodoc\ _MultiCollector is
  (net.TCPConnectionActor & net.ServerLifecycleEventReceiver)
  let _owner: _RecSinkOwner
  let _id: USize
  var _socket: net.TCPConnection = net.TCPConnection.none()

  new create(
    owner: _RecSinkOwner,
    auth: net.TCPServerAuth,
    fd: U32,
    id: USize)
  =>
    _owner = owner
    _id = id
    _socket = net.TCPConnection.server(auth, fd, this, this)

  fun ref _connection(): net.TCPConnection => _socket

  fun ref _on_start_failure(reason: net.StartFailureReason) =>
    _owner.sink_failed("sink collector start failed")

  fun ref _on_received(data: Array[U8] iso): net.ReadAction =>
    _owner.sink_received(_id, String.from_iso_array(consume data))
    net.KeepReading

  fun ref _on_closed() =>
    _owner.sink_closed(_id)

actor \nodoc\ _TestReplayClient is
  (net.TCPConnectionActor & net.ClientLifecycleEventReceiver)
  let _owner: _RecClientOwner
  let _run_id: USize
  var _socket: net.TCPConnection = net.TCPConnection.none()
  var _buf: Array[U8] iso = recover iso Array[U8] end
  var _pending: USize = 0
  embed _queue: Array[Array[ByteSeq] val] = Array[Array[ByteSeq] val]
  var _queue_head: USize = 0
  var _throttled: Bool = false
  let _require_end: Bool
  var _queued_end: Bool = false
  var _finish_writes: Bool = false
  var _closed: Bool = false

  new create(
    owner: _RecClientOwner,
    auth: net.TCPConnectAuth,
    port: U16,
    run_id: USize,
    require_end: Bool = false)
  =>
    _owner = owner
    _run_id = run_id
    _require_end = require_end
    _socket =
      net.TCPConnection.client(auth, "127.0.0.1", port.string(), "", this, this)

  fun ref _connection(): net.TCPConnection => _socket

  fun ref _on_connection_failure(reason: net.ConnectionFailureReason) =>
    if not _closed then
      _closed = true
      _owner.client_failed(_run_id, "client connection failed")
    end

  fun ref _on_received(data: Array[U8] iso): net.ReadAction =>
    if _closed then return net.KeepReading end
    if _buf.size() == 0 then
      _buf = consume data
    else
      let bytes: Array[U8] val = consume data
      _buf.copy_from(bytes, 0, _buf.size(), bytes.size())
    end
    while not _closed do
      if _pending == 0 then
        if _buf.size() < 4 then break end
        let len: USize =
          try
            let raw = _buf.read_u32(0)?
            _buf.trim_in_place(4)
            ifdef littleendian then raw.bswap().usize() else raw.usize() end
          else
            _fail("invalid length")
            return net.KeepReading
          end
        _pending = len
      end
      if _buf.size() < _pending then break end
      let count = _pending = 0
      let tmp = _buf = recover iso Array[U8] end
      (let msg, _buf) = (consume tmp).chop(count)
      match \exhaustive\ _RecMsg.decode_outbound(consume msg)
      | (let pos: U64, let id: String) =>
        _owner.client_resume(_run_id, pos, id)
      | let pos: U64 =>
        _owner.client_checkpointed(_run_id, pos)
      | let err: String =>
        _fail(err)
        return net.KeepReading
      end
    end
    net.KeepReading

  be send_msg(data: Array[ByteSeq] val) =>
    if _closed then return end
    _queue.push(data)
    _flush()

  be send_end(last: U64) =>
    if _closed then return end
    _queue.push(_RecMsg.finish(last))
    _queued_end = true
    _flush()

  be end_writes() =>
    _finish_writes = true
    _flush()

  fun ref _flush() =>
    if _closed or _throttled then return end
    while _queue_head < _queue.size() do
      try
        let next = _queue(_queue_head)?
        match \exhaustive\ _socket.send(next)
        | net.SendAccepted => _queue_head = _queue_head + 1
        | net.SendErrorNotWriteable =>
          _throttled = true
          return
        | net.SendErrorNotConnected =>
          _fail("client write failed")
          return
        end
      else
        return
      end
    end
    if _queue_head > 0 then
      _queue.clear()
      _queue_head = 0
    end

    if _finish_writes then _socket.close() end

  fun ref _on_unthrottled() =>
    _throttled = false
    _flush()

  be close_client() =>
    _closed = true
    _socket.hard_close()

  fun ref _on_closed() =>
    if not _closed then
      if _require_end and ((not _queued_end) or (_queue.size() != 0)) then
        _fail("connection closed before the socket accepted END")
        return
      end
      if (_pending != 0) or (_buf.size() != 0) then
        _fail("truncated replay response")
        return
      end
      _closed = true
      _owner.client_closed(_run_id)
    end

  fun ref _fail(reason: String) =>
    _closed = true
    _socket.hard_close()
    _owner.client_failed(_run_id, reason)

class \nodoc\ iso _RecProcNotify is proc.ProcessNotify
  let _owner: _RecProcOwner
  let _run_id: USize
  let _expect_listen: Bool
  let _prefix: String
  embed _out: _Transcript
  embed _err: _Transcript = _Transcript
  embed _completion: _Completion = _Completion
  var _port_sent: Bool = false

  new iso create(
    owner: _RecProcOwner,
    run_id: USize,
    expect_listen: Bool = true,
    peer: Bool = false,
    stdout_limit: (USize | None) = None)
  =>
    _out = _Transcript(stdout_limit)
    _owner = owner
    _run_id = run_id
    _expect_listen = expect_listen
    _prefix = if peer then "peer 127.0.0.1 " else "listening 127.0.0.1 " end

  fun ref stdout(process: proc.ProcessMonitor ref, data: Array[U8] iso) =>
    _out.append(consume data)
    if _expect_listen and (not _port_sent) then
      let text = _out.string()
      try
        (let status, let address) =
          if text.at("status ") then _StatusAddress(text)?
          else ("", text)
          end
        let nl = address.find("\n")?
        let line = address.trim(0, nl.usize())
        if line.at(_prefix) then
          let port = line.trim(_prefix.size()).u16()?
          _port_sent = true
          if status == "" then _owner.proc_listening(_run_id, port)
          else (_owner as _RecStatusOwner).proc_status(_run_id, status, port)
          end
        end
      end
    end

  fun ref stderr(process: proc.ProcessMonitor ref, data: Array[U8] iso) =>
    _err.append(consume data)

  fun ref failed(process: proc.ProcessMonitor ref, err: proc.ProcessError) =>
    match _completion.failed(err)
    | let terminal: proc.ProcessError =>
      _owner.proc_done(
        _run_id,
        terminal,
        _out.string(),
        _err.string(),
        _out.overflow() or _err.overflow())
    end

  fun ref dispose(
    process: proc.ProcessMonitor ref,
    status: proc.ProcessExitStatus)
  =>
    _owner.proc_done(
      _run_id,
      _completion.exited(status),
      _out.string(),
      _err.string(),
      _out.overflow() or _err.overflow())

primitive \nodoc\ _RecSpawn
  fun apply(
    env: Env,
    binary_name: String,
    arguments: Array[String] val,
    owner: _RecProcOwner,
    run_id: USize,
    expect_listen: Bool = true,
    peer: Bool = false,
    stdout_limit: (USize | None) = None)
    : (proc.ProcessMonitor | proc.ProcessError)
  =>
    let runner =
      try env.args(0)?
      else ""
      end
    let bin = files.Path.join(files.Path.dir(runner), binary_name)
    let path = files.FilePath(files.FileAuth(env.root), bin)
    let args: Array[String] val =
      recover val
        Array[String](arguments.size() + 2)
          .> push(path.path)
          .> append(arguments)
          .> push("--ponymaxthreads=1")
      end
    proc.StartProcess(
      proc.StartProcessAuth(env.root),
      bp.ApplyReleaseBackpressureAuth(env.root),
      _RecProcNotify(owner, run_id, expect_listen, peer, stdout_limit),
      path,
      args,
      [])

primitive \nodoc\ _RecDir
  fun make(auth: files.FileAuth, prefix: String): files.FilePath ? =>
    let full = ifdef posix then "/tmp/" + prefix else prefix end
    files.FilePath.mkdtemp(auth, full)?

class \nodoc\ val _CrashCase
  let status: Bool
  let mode: String
  let program: String
  let cut: U64
  let frames: Array[String] val
  let marker: (String | None)
  let checkpoints: Array[U64] val
  let expected: String

  new val words() =>
    status = true
    mode = ""
    program = "word_count"
    cut = 100
    frames =
      recover val
        let data = Array[String](102)
        for i in coll.Range[USize].till(0, 100) do
          data.push("w" + (i % 70).string())
        end
        data.push("w0 new")
        data.push("w1")
        data
      end
    marker = "w0, 3\nnew, 1\n"
    checkpoints = [102]
    expected = "w0, 3\nnew, 1\nw1, 3\n"

  new val window(mode': String, status': Bool = false) =>
    status = status'
    mode = mode'
    program = "alerts_windowed"
    cut = 2
    marker = None
    frames =
      recover val
        let data = Array[String](6)
        data.push(_PaymentBody('a', 0, 1400))
        data.push(_PaymentBody('a', 2_000_000_000, 1600))
        data.push(_PaymentBody('a', 3_000_000_000, 1500))
        data.push(_PaymentBody('a', 5_000_000_000, 2500))
        if (mode' == "count") or (mode' == "ephemeral") then
          // END alone can hide a lost count. These deposits also take
          // an ephemeral window past its trigger and through removal.
          data.push(_PaymentBody('a', 6_000_000_000, 1200))
          data.push(_PaymentBody('a', 7_000_000_000, 1200))
        end
        data
      end
    checkpoints = if frames.size() == 6 then [4; 6] else [4] end
    expected =
      match mode
      | "ephemeral" => "DepositAlert for a: 8200\n"
      | "count" =>
        "DepositAlert for a: 7000\nDepositAlert for a: 2400\n"
      | "tumbling" =>
        "DepositAlert for a: 4500 ending 4999999999\n" +
          "DepositAlert for a: 2500 ending 9999999999\n"
      else
        "DepositAlert for a: 4500 ending 4999999999\n" +
          "DepositAlert for a: 5600 ending 6999999999\n" +
          "DepositAlert for a: 2500 ending 8999999999\n"
      end

  fun args(port: String, dir: String): Array[String] val =>
    match mode
    | "" => [port; "checkpoint"; dir; "100"; "s-crash"; "status"; "0"]
    | "sliding" if status => [port; "checkpoint"; dir; "s-crash"; "status"; "0"]
    | "sliding" => [port; "checkpoint"; dir; "s-crash"]
    else
      if status then [port; "checkpoint"; dir; "s-crash"; mode; "status"; "0"]
      else [port; "checkpoint"; dir; "s-crash"; mode]
      end
    end

class \nodoc\ iso _TestCrashAndResume is pt.UnitTest
  let _case: _CrashCase

  new iso create(scenario: _CrashCase) => _case = scenario

  fun name(): String =>
    "integration/recovery/crash-and-resume" +
      if _case.mode == "" then ""
      elseif _case.status then "/" + _case.mode + "/status"
      else "/" + _case.mode
      end

  fun apply(h: pt.TestHelper) ? =>
    let dir = _RecDir.make(files.FileAuth(h.env.root), "fitz-rec-crash-")?
    h.long_test(time.Nanos.from_seconds(30))
    let runner = _CrashAndResumeRunner(h, dir, _case)
    h.dispose_when_done(runner)

actor \nodoc\ _CrashAndResumeRunner is
  (_RecSinkOwner & _RecClientOwner & _RecProcOwner)
  let _case: _CrashCase
  let _h: pt.TestHelper
  let _dir: files.FilePath
  let _receiver: _MultiReceiver
  var _sink_port: U16 = 0
  var _proc: (proc.ProcessMonitor | None) = None
  var _client: (_TestReplayClient | None) = None
  var _stage: USize = 0
  var _killed_first: Bool = false
  var _resumed: Bool = false
  var _status_port: String = ""
  var _input_port: U16 = 0
  var _checks: (_StatusChecks | None) = None
  var _first_ack: Bool = false
  var _acks: USize = 0
  var _proc_finished: Bool = false
  var _sink_finished: Bool = false
  var _client_finished: Bool = false
  embed _sink1: String ref = String
  embed _sink2: String ref = String
  embed _sink3: String ref = String
  var _stopping: Bool = false
  var _completed: Bool = false
  var _cleaned: Bool = false

  new create(h: pt.TestHelper, dir: files.FilePath, scenario: _CrashCase) =>
    _case = scenario
    _h = h
    _dir = dir
    _receiver = _MultiReceiver(this, net.TCPListenAuth(h.env.root))

  be sink_listened(port: U16) =>
    if _stopping or _completed then return end
    _sink_port = port
    _launch(1)

  fun ref _launch(run_id: USize) =>
    _stage = run_id
    _resumed = false
    _proc_finished = false
    _sink_finished = false
    _client_finished = false
    let args = _case.args(_sink_port.string(), _dir.path)
    match \exhaustive\ _RecSpawn(_h.env, _case.program, args, this, run_id)
    | let p: proc.ProcessMonitor => _proc = p
    | let err: proc.ProcessError => _fail("spawn failed: " + err.string())
    end

  be proc_listening(run_id: USize, port: U16) =>
    if _stopping or _completed or (run_id != _stage) then return end
    if _case.status then
      _fail("missing replay status address")
      return
    end
    _connect(port)

  be proc_status(run_id: USize, status: String, port: U16) =>
    if _stopping or _completed or (run_id != _stage) then return end
    if not _case.status then
      _fail("unexpected replay status address")
      return
    end
    _status_port = status
    _input_port = port
    if _case.mode != "" then
      // The second run restores the open window. The third restores the
      // completion marker after END has removed all keys.
      _checks = _StatusChecks.window(status, if run_id == 2 then 1 else 0 end)
      _query()
      return
    end
    let count: USize =
      match run_id
      | 1 => 0
      | 2 => 70
      else 71
      end
    _checks = _StatusChecks.replay(status, count)
    _query()

  be failed(reason: String) => _fail(reason)

  be status_received() => _query()

  fun ref _query() =>
    if _stopping or _completed then return end
    match _checks
    | let checks: _StatusChecks =>
      if checks.start_next(this, _h.env.root) then return end
      _checks = None
      if _resumed then _kill() else _connect(_input_port) end
    else _fail("unexpected status reply")
    end

  fun ref _connect(port: U16) =>
    _client =
      _TestReplayClient(
        this, net.TCPConnectAuth(_h.env.root), port, _stage, _stage != 1)

  be client_resume(run_id: USize, pos: U64, stream_id: String) =>
    if _stopping or _completed or (run_id != _stage) then return end
    if stream_id != "s-crash" then
      _fail("run " + run_id.string() + " bad stream_id " + stream_id)
      return
    end
    let client =
      match _client
      | let c: _TestReplayClient => c
      else
        _fail("missing client")
        return
      end
    let last = _case.frames.size().u64()
    let start: U64 =
      match run_id
      | 1 => 0
      | 2 => _case.cut
      else last
      end
    if _resumed or (pos != start) then
      _fail("run " + run_id.string() + " unexpected RESUME " + pos.string())
      return
    end
    _resumed = true
    let stop = if run_id == 1 then _case.cut else last end
    try
      for i in coll.Range[U64].till(start, stop) do
        client.send_msg(_RecMsg.data(i + 1, _case.frames(i.usize())?)?)
      end
      if run_id != 1 then client.send_end(last) end
    else
      _fail("encode failed")
    end

  be client_checkpointed(run_id: USize, pos: U64) =>
    if _stopping or _completed or (run_id != _stage) then return end
    if not _resumed then
      _fail("CHECKPOINTED before RESUME")
      return
    end
    match run_id
    | 1 =>
      if _first_ack or (pos != _case.cut) then
        _fail("run 1 unexpected CHECKPOINTED " + pos.string())
        return
      end
      _first_ack = true
      if (_case.mode != "") and _case.status then
        _checks = _StatusChecks.window(_status_port, 1, true)
        _query()
      elseif _case.marker is None then
        _kill()
      else
        try
          let next = _case.frames(pos.usize())?
          (_client as _TestReplayClient).send_msg(_RecMsg.data(pos + 1, next)?)
        else
          _fail("cannot send uncheckpointed frame")
        end
      end
    | 2 =>
      try
        if pos != _case.checkpoints(_acks)? then error end
        _acks = _acks + 1
      else
        _fail("run 2 unexpected CHECKPOINTED " + pos.string())
      end
    | 3 => _fail("run 3 sent redundant CHECKPOINTED")
    end

  fun ref _kill() =>
    match _proc
    | let p: proc.ProcessMonitor =>
      _killed_first = true
      p.dispose()
    else _fail("missing worker")
    end

  be sink_received(conn_id: USize, text: String) =>
    if _stopping or _completed then return end
    match conn_id
    | 1 =>
      _sink1.append(text)
      match _case.marker
      | let marker: String =>
        if _first_ack and (not _killed_first) and (_checks is None) and
          _sink1.contains(marker)
        then
          // Frame 101 has reached the sink but only 100 frames are durable.
          _checks = _StatusChecks.live(_status_port, 71)
          _query()
        end
      end
    | 2 => _sink2.append(text)
    | 3 => _sink3.append(text)
    end

  be sink_closed(conn_id: USize) =>
    if _stopping or _completed or (conn_id != _stage) then return end
    _sink_finished = true
    _maybe_advance()

  be sink_unused_ok() => None
  be sink_failed(reason: String) => _fail(reason)

  be client_closed(run_id: USize) =>
    if _stopping or _completed or (run_id != _stage) then return end
    _client = None
    _client_finished = true
    _maybe_advance()

  be client_failed(run_id: USize, reason: String) =>
    if (run_id == 1) and _killed_first then return end
    _fail("client " + run_id.string() + ": " + reason)

  be proc_done(
    run_id: USize,
    status: _Status,
    out: String,
    err: String,
    overflow: Bool)
  =>
    _proc = None
    if _stopping or _completed then
      _finish_stopping()
      return
    end
    match run_id
    | 1 =>
      match _client = None
      | let c: _TestReplayClient => c.close_client()
      end
      if not _killed_first then
        _fail("run 1 exited early: " + status.string() + " err=" + err)
        return
      end
      match status
      | let sig: proc.Signaled if sig.signal() > 0 => None
      else
        _fail("run 1 expected Signaled, got " + status.string())
        return
      end
      _proc_finished = true
      _client_finished = true
      _maybe_advance()
    | 2 | 3 =>
      let records: String = "records " + _case.frames.size().string() + "\n"
      if not _check_clean(run_id, status, out, err, overflow, records) then
        return
      end
      _proc_finished = true
      _maybe_advance()
    end

  fun ref _maybe_advance() =>
    if (not _proc_finished) or (not _sink_finished) or (not _client_finished)
    then
      return
    end
    if not _resumed then
      _fail("run " + _stage.string() + " missing RESUME")
      return
    end
    match _stage
    | 1 =>
      if (_case.marker is None) and (_sink1.size() != 0) then
        _fail("run 1 unexpected sink output: " + _sink1.clone())
        return
      end
      _launch(2)
    | 2 =>
      if _acks != _case.checkpoints.size() then
        _fail("run 2 missing CHECKPOINTED")
        return
      end
      if _sink2.clone() != _case.expected then
        _fail("run 2 unexpected sink output: " + _sink2.clone())
        return
      end
      _launch(3)
    | 3 =>
      if _sink3.size() != 0 then
        _fail("run 3 unexpected sink output: " + _sink3.clone())
        return
      end
      _succeed()
    end

  fun ref _check_clean(
    run_id: USize,
    status: _Status,
    out: String,
    err: String,
    overflow: Bool,
    want_records: String)
    : Bool
  =>
    match status
    | let ex: proc.Exited if ex.exit_code() == 0 => None
    else
      _fail(
        "run " + run_id.string() + " failed: " + status.string() + " " + err)
      return false
    end
    if overflow or (err.size() != 0) or (not out.contains(want_records)) then
      _fail(
        "run " + run_id.string() + " bad output out=" + out + " err=" + err)
      return false
    end
    true

  fun ref _fail(reason: String) =>
    if _stopping or _completed then return end
    _stopping = true
    _h.fail(reason)
    _receiver.shutdown()
    match _client = None
    | let c: _TestReplayClient => c.close_client()
    end
    match _proc
    | let p: proc.ProcessMonitor => p.dispose()
    else _finish_stopping()
    end

  fun ref _succeed() =>
    if _completed then return end
    _completed = true
    _receiver.shutdown()
    match _client = None
    | let c: _TestReplayClient => c.close_client()
    end
    _cleanup_dir()
    _h.complete(true)

  fun ref _finish_stopping() =>
    if (_proc is None) and (not _completed) then
      _completed = true
      _cleanup_dir()
      _h.complete(false)
    end

  fun ref _cleanup_dir() =>
    if (_proc is None) and (not _cleaned) then
      _cleaned = true
      _dir.remove()
    end

  be dispose() =>
    _stopping = true
    _receiver.shutdown()
    match _client = None
    | let c: _TestReplayClient => c.close_client()
    end
    match _proc
    | let p: proc.ProcessMonitor => p.dispose()
    end
    _cleanup_dir()

class \nodoc\ iso _TestRecoveryUnavailable is pt.UnitTest
  fun name(): String => "integration/recovery/unavailable"

  fun apply(h: pt.TestHelper) ? =>
    let dir = _RecDir.make(files.FileAuth(h.env.root), "fitz-rec-unavail-")?
    h.long_test(time.Nanos.from_seconds(25))
    let runner = _FaultPreservesRunner(h, dir, true)
    h.dispose_when_done(runner)

class \nodoc\ iso _TestRecoveryWrongFrame is pt.UnitTest
  fun name(): String => "integration/recovery/wrong-frame"

  fun apply(h: pt.TestHelper) ? =>
    let dir = _RecDir.make(files.FileAuth(h.env.root), "fitz-rec-wrong-")?
    h.long_test(time.Nanos.from_seconds(25))
    let runner = _FaultPreservesRunner(h, dir, false)
    h.dispose_when_done(runner)

actor \nodoc\ _FaultPreservesRunner is
  (_RecSinkOwner & _RecClientOwner & _RecProcOwner)
  let _h: pt.TestHelper
  let _dir: files.FilePath
  let _unavail: Bool
  let _receiver: _MultiReceiver
  var _sink_port: U16 = 0
  var _proc: (proc.ProcessMonitor | None) = None
  var _client: (_TestReplayClient | None) = None
  var _stage: USize = 0
  var _stopping: Bool = false
  var _completed: Bool = false
  var _cleaned: Bool = false

  new create(h: pt.TestHelper, dir: files.FilePath, unavail: Bool) =>
    _h = h
    _dir = dir
    _unavail = unavail
    _receiver = _MultiReceiver(this, net.TCPListenAuth(h.env.root))

  be sink_listened(port: U16) =>
    if _stopping or _completed then return end
    _sink_port = port
    _launch(1)

  fun ref _launch(run_id: USize) =>
    _stage = run_id
    let args: Array[String] val =
      if (run_id == 2) and _unavail then
        [ _sink_port.string(); "checkpoint"; _dir.path; "2"; "s-fault"
          "status"; "0" ]
      else [_sink_port.string(); "checkpoint"; _dir.path; "2"; "s-fault"]
      end
    match \exhaustive\ _RecSpawn(_h.env, "word_count", args, this, run_id)
    | let p: proc.ProcessMonitor => _proc = p
    | let err: proc.ProcessError => _fail("spawn failed: " + err.string())
    end

  be proc_listening(run_id: USize, port: U16) =>
    if _stopping or _completed or (run_id != _stage) then return end
    if (run_id == 2) and _unavail then
      _fail("missing replay status address")
      return
    end
    _connect(run_id, port)

  be proc_status(run_id: USize, status: String, port: U16) =>
    if _stopping or _completed or (run_id != _stage) then return end
    if (run_id != 2) or (not _unavail) then
      _fail("unexpected replay status address")
      return
    end
    _connect(run_id, port)

  fun ref _connect(run_id: USize, port: U16) =>
    _client =
      _TestReplayClient(this, net.TCPConnectAuth(_h.env.root), port, run_id)

  be client_resume(run_id: USize, pos: U64, stream_id: String) =>
    if _stopping or _completed or (run_id != _stage) then return end
    let client =
      match _client
      | let c: _TestReplayClient => c
      else return
      end
    match run_id
    | 1 =>
      if pos != 0 then
        _fail("run 1 expected 0")
        return
      end
      try
        client.send_msg(_RecMsg.data(1, "a")?)
        client.send_msg(_RecMsg.data(2, "b")?)
        client.send_msg(_RecMsg.finish(2))
      else _fail("encode failed")
      end
    | 2 =>
      if pos != 2 then
        _fail("run 2 expected 2, got " + pos.string())
        return
      end
      if _unavail then
        client.send_msg(_RecMsg.unavailable(5))
      else
        try client.send_msg(_RecMsg.data(4, "c")?)
        else _fail("encode failed")
        end
      end
    | 3 =>
      if pos != 2 then
        _fail("run 3 expected intact checkpoint 2, got " + pos.string())
        return
      end
      client.send_msg(_RecMsg.finish(2))
    end

  be client_checkpointed(run_id: USize, pos: U64) => None
  be client_closed(run_id: USize) => None

  be client_failed(run_id: USize, reason: String) =>
    if run_id != 2 then
      _fail("client " + run_id.string() + ": " + reason)
    end

  be sink_received(conn_id: USize, text: String) => None
  be sink_closed(conn_id: USize) => None
  be sink_unused_ok() => None
  be sink_failed(reason: String) => _fail(reason)

  be proc_done(
    run_id: USize,
    status: _Status,
    out: String,
    err: String,
    overflow: Bool)
  =>
    _proc = None
    if _stopping or _completed then
      _finish_stopping()
      return
    end
    match _client = None
    | let c: _TestReplayClient => c.close_client()
    end
    match run_id
    | 1 =>
      match status
      | let ex: proc.Exited if (ex.exit_code() == 0) and
          (err.size() == 0) and (not overflow) and out.contains("records 2\n")
      =>
        _launch(2)
      else _fail("run 1 failed: " + status.string() + " " + err)
      end
    | 2 =>
      let want =
        if _unavail then "input / sender cannot resume from 2 (earliest 5)"
        else "input / unexpected frame number"
        end
      match status
      | let ex: proc.Exited if (ex.exit_code() == 1) and err.contains(want) =>
        _launch(3)
      else _fail("run 2 expected fail " + want + ", got " + err)
      end
    | 3 =>
      match status
      | let ex: proc.Exited if (ex.exit_code() == 0) and
          (err.size() == 0) and (not overflow) and out.contains("records 2\n")
      =>
        _succeed()
      else _fail("run 3 failed: " + status.string() + " " + err)
      end
    end

  fun ref _fail(reason: String) =>
    if _stopping or _completed then return end
    _stopping = true
    _h.fail(reason)
    _receiver.shutdown()
    match _client = None
    | let c: _TestReplayClient => c.close_client()
    end
    match _proc
    | let p: proc.ProcessMonitor => p.dispose()
    else _finish_stopping()
    end

  fun ref _succeed() =>
    if _completed then return end
    _completed = true
    _receiver.shutdown()
    match _client = None
    | let c: _TestReplayClient => c.close_client()
    end
    _cleanup_dir()
    _h.complete(true)

  fun ref _finish_stopping() =>
    if (_proc is None) and (not _completed) then
      _completed = true
      _cleanup_dir()
      _h.complete(false)
    end

  fun ref _cleanup_dir() =>
    if (_proc is None) and (not _cleaned) then
      _cleaned = true
      _dir.remove()
    end

  be dispose() =>
    _stopping = true
    _receiver.shutdown()
    match _client = None
    | let c: _TestReplayClient => c.close_client()
    end
    match _proc
    | let p: proc.ProcessMonitor => p.dispose()
    end
    _cleanup_dir()

class \nodoc\ iso _TestRecoveryStreamMismatch is pt.UnitTest
  fun name(): String => "integration/recovery/stream-mismatch"

  fun apply(h: pt.TestHelper) ? =>
    let dir = _RecDir.make(files.FileAuth(h.env.root), "fitz-rec-stream-")?
    h.long_test(time.Nanos.from_seconds(25))
    let runner = _StreamMismatchRunner(h, dir)
    h.dispose_when_done(runner)

actor \nodoc\ _StreamMismatchRunner is
  (_RecSinkOwner & _RecClientOwner & _RecProcOwner)
  let _h: pt.TestHelper
  let _dir: files.FilePath
  let _receiver: _MultiReceiver
  var _sink_port: U16 = 0
  var _proc: (proc.ProcessMonitor | None) = None
  var _client: (_TestReplayClient | None) = None
  var _stopping: Bool = false
  var _completed: Bool = false
  var _cleaned: Bool = false

  new create(h: pt.TestHelper, dir: files.FilePath) =>
    _h = h
    _dir = dir
    _receiver = _MultiReceiver(this, net.TCPListenAuth(h.env.root))

  be sink_listened(port: U16) =>
    if _stopping or _completed then return end
    _sink_port = port
    _launch(1, "s-alpha")

  fun ref _launch(run_id: USize, stream_id: String) =>
    let args: Array[String] val =
      [_sink_port.string(); "checkpoint"; _dir.path; "2"; stream_id]
    match \exhaustive\ _RecSpawn(_h.env, "word_count", args, this, run_id)
    | let p: proc.ProcessMonitor => _proc = p
    | let err: proc.ProcessError => _fail("spawn failed: " + err.string())
    end

  be proc_listening(run_id: USize, port: U16) =>
    if _stopping or _completed or (run_id != 1) then return end
    _client =
      _TestReplayClient(this, net.TCPConnectAuth(_h.env.root), port, run_id)

  be client_resume(run_id: USize, pos: U64, stream_id: String) =>
    if _stopping or _completed or (run_id != 1) then return end
    match _client
    | let c: _TestReplayClient =>
      try
        c.send_msg(_RecMsg.data(1, "a")?)
        c.send_msg(_RecMsg.data(2, "b")?)
        c.send_msg(_RecMsg.finish(2))
      else _fail("encode failed")
      end
    end

  be client_checkpointed(run_id: USize, pos: U64) => None
  be client_closed(run_id: USize) => None

  be client_failed(run_id: USize, reason: String) =>
    if run_id != 2 then
      _fail("client " + run_id.string() + ": " + reason)
    end

  be sink_received(conn_id: USize, text: String) => None
  be sink_closed(conn_id: USize) => None
  be sink_unused_ok() => None
  be sink_failed(reason: String) => _fail(reason)

  be proc_done(
    run_id: USize,
    status: _Status,
    out: String,
    err: String,
    overflow: Bool)
  =>
    _proc = None
    if _stopping or _completed then
      _finish_stopping()
      return
    end
    match _client = None
    | let c: _TestReplayClient => c.close_client()
    end
    match run_id
    | 1 =>
      match status
      | let ex: proc.Exited if (ex.exit_code() == 0) and
          (err.size() == 0) and (not overflow)
      =>
        _launch(2, "s-beta")
      else _fail("run 1 failed: " + err)
      end
    | 2 =>
      let want = "checkpoint / read / incompatible checkpoint description"
      match status
      | let ex: proc.Exited if (ex.exit_code() == 1) and err.contains(want) =>
        _succeed()
      else _fail("run 2 expected incompatible description, got " + err)
      end
    end

  fun ref _fail(reason: String) =>
    if _stopping or _completed then return end
    _stopping = true
    _h.fail(reason)
    _receiver.shutdown()
    match _client = None
    | let c: _TestReplayClient => c.close_client()
    end
    match _proc
    | let p: proc.ProcessMonitor => p.dispose()
    else _finish_stopping()
    end

  fun ref _succeed() =>
    if _completed then return end
    _completed = true
    _receiver.shutdown()
    match _client = None
    | let c: _TestReplayClient => c.close_client()
    end
    _cleanup_dir()
    _h.complete(true)

  fun ref _finish_stopping() =>
    if (_proc is None) and (not _completed) then
      _completed = true
      _cleanup_dir()
      _h.complete(false)
    end

  fun ref _cleanup_dir() =>
    if (_proc is None) and (not _cleaned) then
      _cleaned = true
      _dir.remove()
    end

  be dispose() =>
    _stopping = true
    _receiver.shutdown()
    match _client = None
    | let c: _TestReplayClient => c.close_client()
    end
    match _proc
    | let p: proc.ProcessMonitor => p.dispose()
    end
    _cleanup_dir()

class \nodoc\ iso _TestRecoveryStartupFailure is pt.UnitTest
  let _occupied: Bool

  new iso create(occupied: Bool) => _occupied = occupied

  fun name(): String =>
    if _occupied then "integration/recovery/status-occupied"
    else "integration/recovery/corrupt-checkpoint"
    end

  fun apply(h: pt.TestHelper) ? =>
    let dir = _RecDir.make(files.FileAuth(h.env.root), "fitz-rec-corrupt-")?
    h.long_test(time.Nanos.from_seconds(25))
    let runner = _RecoveryStartupRunner(h, dir, _occupied)
    h.dispose_when_done(runner)

actor \nodoc\ _RecoveryStartupRunner is
  (_RecSinkOwner & _RecClientOwner & _RecProcOwner)
  let _h: pt.TestHelper
  let _dir: files.FilePath
  let _occupied: Bool
  var _receiver: _MultiReceiver
  var _sink_port: U16 = 0
  var _proc: (proc.ProcessMonitor | None) = None
  var _client: (_TestReplayClient | None) = None
  var _stage: USize = 0
  var _stopping: Bool = false
  var _completed: Bool = false
  var _cleaned: Bool = false

  new create(h: pt.TestHelper, dir: files.FilePath, occupied: Bool) =>
    _occupied = occupied
    _h = h
    _dir = dir
    _receiver = _MultiReceiver(this, net.TCPListenAuth(h.env.root))

  be sink_listened(port: U16) =>
    if _stopping or _completed then return end
    _sink_port = port
    if _stage == 0 then
      _launch(1)
    elseif _stage == 2 then
      _launch(2)
    end

  fun ref _launch(run_id: USize) =>
    _stage = run_id
    let args: Array[String] val =
      if run_id == 1 then
        [_sink_port.string(); "checkpoint"; _dir.path; "2"; "s-corrupt"]
      else
        let port = if _occupied then _sink_port.string() else "0" end
        [ _sink_port.string(); "checkpoint"; _dir.path; "2"; "s-corrupt"
          "status"; port ]
      end
    match \exhaustive\
      _RecSpawn(_h.env, "word_count", args, this, run_id, run_id == 1)
    | let p: proc.ProcessMonitor => _proc = p
    | let err: proc.ProcessError => _fail("spawn failed: " + err.string())
    end

  be proc_listening(run_id: USize, port: U16) =>
    if _stopping or _completed or (run_id != 1) then return end
    _client =
      _TestReplayClient(this, net.TCPConnectAuth(_h.env.root), port, run_id)

  be client_resume(run_id: USize, pos: U64, stream_id: String) =>
    if _stopping or _completed or (run_id != 1) then return end
    match _client
    | let c: _TestReplayClient =>
      try
        c.send_msg(_RecMsg.data(1, "alpha")?)
        c.send_msg(_RecMsg.data(2, "beta")?)
        c.send_msg(_RecMsg.finish(2))
      else _fail("encode failed")
      end
    end

  be client_checkpointed(run_id: USize, pos: U64) => None
  be client_closed(run_id: USize) => None

  be client_failed(run_id: USize, reason: String) =>
    _fail("client " + run_id.string() + ": " + reason)

  be sink_received(conn_id: USize, text: String) => None
  be sink_closed(conn_id: USize) => None
  be sink_failed(reason: String) => _fail(reason)

  be sink_unused_ok() =>
    if not (_stopping or _completed) then _succeed() end

  be proc_done(
    run_id: USize,
    status: _Status,
    out: String,
    err: String,
    overflow: Bool)
  =>
    _proc = None
    if _stopping or _completed then
      _finish_stopping()
      return
    end
    match _client = None
    | let c: _TestReplayClient => c.close_client()
    end
    match run_id
    | 1 =>
      match status
      | let ex: proc.Exited if ex.exit_code() == 0 =>
        if (not _occupied) and (not _CorruptDigest(_dir)) then
          _fail("failed to corrupt current checkpoint")
          return
        end
        _receiver.shutdown()
        _stage = 2
        _receiver = _MultiReceiver(this, net.TCPListenAuth(_h.env.root))
      else _fail("run 1 failed: " + err)
      end
    | 2 =>
      let want =
        if _occupied then "status / listen failed"
        else "checkpoint / read / invalid checkpoint image"
        end
      match status
      | let ex: proc.Exited if (ex.exit_code() == 1) and
          err.contains(want) and (out.size() == 0)
      =>
        _receiver.verify_unused(_h.env.root)
      else _fail("run 2 expected " + want + ", got " + status.string() +
        " out=" + out + " err=" + err)
      end
    end

  fun ref _fail(reason: String) =>
    if _stopping or _completed then return end
    _stopping = true
    _h.fail(reason)
    _receiver.shutdown()
    match _client = None
    | let c: _TestReplayClient => c.close_client()
    end
    match _proc
    | let p: proc.ProcessMonitor => p.dispose()
    else _finish_stopping()
    end

  fun ref _succeed() =>
    if _completed then return end
    _completed = true
    _receiver.shutdown()
    _cleanup_dir()
    _h.complete(true)

  fun ref _finish_stopping() =>
    if (_proc is None) and (not _completed) then
      _completed = true
      _cleanup_dir()
      _h.complete(false)
    end

  fun ref _cleanup_dir() =>
    if (_proc is None) and (not _cleaned) then
      _cleaned = true
      _dir.remove()
    end

  be dispose() =>
    _stopping = true
    _receiver.shutdown()
    match _client = None
    | let c: _TestReplayClient => c.close_client()
    end
    match _proc
    | let p: proc.ProcessMonitor => p.dispose()
    end
    _cleanup_dir()

class \nodoc\ iso _TestRecoveryLocked is pt.UnitTest
  fun name(): String => "integration/recovery/locked"

  fun apply(h: pt.TestHelper) ? =>
    let dir = _RecDir.make(files.FileAuth(h.env.root), "fitz-rec-lock-")?
    h.long_test(time.Nanos.from_seconds(25))
    let runner = _LockedRunner(h, dir)
    h.dispose_when_done(runner)

actor \nodoc\ _LockedRunner is
  (_RecSinkOwner & _RecClientOwner & _RecProcOwner)
  let _h: pt.TestHelper
  let _dir: files.FilePath
  let _receiver: _MultiReceiver
  var _sink_port: U16 = 0
  var _w1_port: U16 = 0
  var _p1: (proc.ProcessMonitor | None) = None
  var _p2: (proc.ProcessMonitor | None) = None
  var _client: (_TestReplayClient | None) = None
  var _stopping: Bool = false
  var _completed: Bool = false
  var _cleaned: Bool = false

  new create(h: pt.TestHelper, dir: files.FilePath) =>
    _h = h
    _dir = dir
    _receiver = _MultiReceiver(this, net.TCPListenAuth(h.env.root))

  be sink_listened(port: U16) =>
    if _stopping or _completed then return end
    _sink_port = port
    let args: Array[String] val =
      [_sink_port.string(); "checkpoint"; _dir.path; "10"; "s-lock"]
    match \exhaustive\ _RecSpawn(_h.env, "word_count", args, this, 1)
    | let p: proc.ProcessMonitor => _p1 = p
    | let err: proc.ProcessError => _fail("spawn 1 failed: " + err.string())
    end

  be proc_listening(run_id: USize, port: U16) =>
    if _stopping or _completed or (run_id != 1) then return end
    _w1_port = port
    let args: Array[String] val =
      [_sink_port.string(); "checkpoint"; _dir.path; "10"; "s-lock"]
    match \exhaustive\ _RecSpawn(_h.env, "word_count", args, this, 2, false)
    | let p: proc.ProcessMonitor => _p2 = p
    | let err: proc.ProcessError => _fail("spawn 2 failed: " + err.string())
    end

  be client_resume(run_id: USize, pos: U64, stream_id: String) =>
    if _stopping or _completed then return end
    match _client
    | let c: _TestReplayClient => c.send_msg(_RecMsg.finish(0))
    end

  be client_checkpointed(run_id: USize, pos: U64) => None
  be client_closed(run_id: USize) => None
  be client_failed(run_id: USize, reason: String) => _fail(reason)
  be sink_received(conn_id: USize, text: String) => None
  be sink_closed(conn_id: USize) => None
  be sink_unused_ok() => None
  be sink_failed(reason: String) => _fail(reason)

  be proc_done(
    run_id: USize,
    status: _Status,
    out: String,
    err: String,
    overflow: Bool)
  =>
    if run_id == 1 then _p1 = None else _p2 = None end
    if _stopping or _completed then
      _finish_stopping()
      return
    end
    match run_id
    | 2 =>
      let want = "checkpoint / storage / store locked"
      match status
      | let ex: proc.Exited if (ex.exit_code() == 1) and err.contains(want) =>
        _client =
          _TestReplayClient(this, net.TCPConnectAuth(_h.env.root), _w1_port, 1)
      else _fail("second worker expected locked error, got " + err)
      end
    | 1 =>
      match status
      | let ex: proc.Exited if (ex.exit_code() == 0) and
          (err.size() == 0) and (not overflow) and out.contains("records 0\n")
      =>
        _succeed()
      else _fail("first worker failed: " + status.string() + " " + err)
      end
    end

  fun ref _fail(reason: String) =>
    if _stopping or _completed then return end
    _stopping = true
    _h.fail(reason)
    _receiver.shutdown()
    match _client = None
    | let c: _TestReplayClient => c.close_client()
    end
    match _p1
    | let p: proc.ProcessMonitor => p.dispose()
    end
    match _p2
    | let p: proc.ProcessMonitor => p.dispose()
    end
    _finish_stopping()

  fun ref _succeed() =>
    if _completed then return end
    _completed = true
    _receiver.shutdown()
    match _client = None
    | let c: _TestReplayClient => c.close_client()
    end
    _cleanup_dir()
    _h.complete(true)

  fun ref _finish_stopping() =>
    if (_p1 is None) and (_p2 is None) and (not _completed) then
      _completed = true
      _cleanup_dir()
      _h.complete(false)
    end

  fun ref _cleanup_dir() =>
    if (_p1 is None) and (_p2 is None) and (not _cleaned) then
      _cleaned = true
      _dir.remove()
    end

  be dispose() =>
    _stopping = true
    _receiver.shutdown()
    match _client = None
    | let c: _TestReplayClient => c.close_client()
    end
    match _p1
    | let p: proc.ProcessMonitor => p.dispose()
    end
    match _p2
    | let p: proc.ProcessMonitor => p.dispose()
    end
    _cleanup_dir()

// With blue and red these keys force another verifier step after 64 entries.
primitive \nodoc\ _VerifyWords
  fun apply(suffix: String): String =>
    let text = recover trn String end
    var n: USize = 0
    while n < 63 do
      text.append(n.string())
      text.append(suffix)
      n = n + 1
    end
    consume text

class \nodoc\ iso _TestReplaySenderExample is pt.UnitTest
  fun name(): String => "integration/recovery/replay-sender-example"

  fun apply(h: pt.TestHelper) ? =>
    let auth = files.FileAuth(h.env.root)
    let root = _RecDir.make(auth, "fitz-rec-ex-")?
    let runner =
      try
        let ckpt = files.FilePath.from(root, "ckpt", root.caps)?
        h.assert_true(ckpt.mkdir())
        let prefix = _VerifyWords(" ")
        let input2 = files.FilePath.from(root, "input2.txt", root.caps)?
        let f2 = files.CreateFile(input2) as files.File
        f2.write(prefix + "blue red\nblue\n")
        f2.dispose()
        let input3 = files.FilePath.from(root, "input3.txt", root.caps)?
        let f3 = files.CreateFile(input3) as files.File
        f3.write(prefix + "blue red\nblue\nred\n")
        f3.dispose()
        let input1 = files.FilePath.from(root, "input1.txt", root.caps)?
        let f1 = files.CreateFile(input1) as files.File
        f1.write(prefix + "blue red\n")
        f1.dispose()
        _ReplaySenderExampleRunner(h, root, ckpt, input2, input3, input1)
      else
        root.remove()
        error
      end
    h.long_test(time.Nanos.from_seconds(30))
    h.dispose_when_done(runner)

actor \nodoc\ _ReplaySenderExampleRunner is (_RecSinkOwner & _RecProcOwner)
  let _h: pt.TestHelper
  let _root: files.FilePath
  let _ckpt: files.FilePath
  let _input2: files.FilePath
  let _input3: files.FilePath
  let _input1: files.FilePath
  let _receiver: _MultiReceiver
  var _sink_port: U16 = 0
  var _worker: (proc.ProcessMonitor | None) = None
  var _sender: (proc.ProcessMonitor | None) = None
  var _foreign: (files.FilePath | None) = None
  var _round: USize = 0
  var _worker_ok: Bool = false
  var _sender_ok: Bool = false
  var _sink_done: Bool = false
  embed _sink1: String ref = String
  embed _sink3: String ref = String
  embed _sink4: String ref = String
  var _stopping: Bool = false
  var _completed: Bool = false
  var _cleaned: Bool = false

  new create(
    h: pt.TestHelper,
    root: files.FilePath,
    ckpt: files.FilePath,
    input2: files.FilePath,
    input3: files.FilePath,
    input1: files.FilePath)
  =>
    _h = h
    _root = root
    _ckpt = ckpt
    _input2 = input2
    _input3 = input3
    _input1 = input1
    _receiver = _MultiReceiver(this, net.TCPListenAuth(h.env.root))

  be sink_listened(port: U16) =>
    if _stopping or _completed then return end
    _sink_port = port
    _start_round(1)

  fun ref _start_round(round: USize) =>
    _round = round
    _worker_ok = false
    _sender_ok = false
    _sink_done = false
    let dir =
      match _foreign
      | let other: files.FilePath => other
      else _ckpt
      end
    let stream = if round == 2 then "other" else "s-ex" end
    let args: Array[String] val =
      [_sink_port.string(); "checkpoint"; dir.path; "1"; stream]
    match \exhaustive\ _RecSpawn(_h.env, "word_count", args, this, round * 10)
    | let p: proc.ProcessMonitor => _worker = p
    | let err: proc.ProcessError => _fail("spawn worker: " + err.string())
    end

  be proc_listening(run_id: USize, port: U16) =>
    if _stopping or _completed or (run_id != (_round * 10)) then return end
    let file_path =
      match _round
      | 1 | 2 => _input2.path
      | 3 | 4 | 6 => _input3.path
      else _input1.path
      end
    let stream_id =
      match _round
      | 6 => "s-wrong"
      | 2 => "other"
      else "s-ex"
      end
    let args: Array[String] val =
      ["127.0.0.1"; port.string(); file_path; stream_id]
    match \exhaustive\
      _RecSpawn(_h.env, "replay_sender", args, this, (_round * 10) + 1, false)
    | let p: proc.ProcessMonitor => _sender = p
    | let err: proc.ProcessError => _fail("spawn sender: " + err.string())
    end

  be sink_received(conn_id: USize, text: String) =>
    if _stopping or _completed then return end
    match conn_id
    | 1 => _sink1.append(text)
    | 3 => _sink3.append(text)
    | 4 => _sink4.append(text)
    end

  be sink_closed(conn_id: USize) =>
    if _stopping or _completed or (conn_id != _round) then return end
    _sink_done = true
    _maybe_advance()

  be sink_unused_ok() => None
  be sink_failed(reason: String) => _fail(reason)

  be proc_done(
    run_id: USize,
    status: _Status,
    out: String,
    err: String,
    overflow: Bool)
  =>
    if (run_id % 10) == 0 then _worker = None else _sender = None end
    if _stopping or _completed then
      _finish_stopping()
      return
    end
    if run_id >= 70 then
      try
        if overflow then error end
        let code = (status as proc.Exited).exit_code()
        if run_id == 70 then
          let expected: String = "checkpoint 2 no-marker " + _digest()? + "\n"
          if (code != 0) or (out != expected) or (err != "") then error end
          _verify(80, "s-wrong")
        elseif run_id == 80 then
          let expected =
            "Word Count / Input / checkpoint / read / " +
            "incompatible checkpoint description\n"
          if (code != 1) or (out != "") or (err != expected) then error end
          _archive(90, _FixtureFile.read(_ckpt, "current")?)?
        else
          _archive_result(run_id, code, out, err)?
        end
      else
        _fail("verification " + run_id.string() + " " + status.string() +
          " " + out + err)
      end
      return
    end
    if (_round == 5) or (_round == 6) then
      match status
      | let ex: proc.Exited if ex.exit_code() == 1 => None
      else
        _fail(
          "round " + _round.string() + " expected exit 1, got " +
            status.string() + " " + err)
        return
      end
      if (run_id % 10) == 0 then
        if (_round == 5) and
          (not err.contains("sender cannot resume from 3 (earliest 1)"))
        then
          _fail("round 5 worker expected unavailable error, got " + err)
          return
        end
        _worker_ok = true
      else
        let want =
          if _round == 5 then "resume position beyond end of stream"
          else "stream id mismatch"
          end
        if not err.contains(want) then
          _fail("round " + _round.string() + " sender expected " + want +
            ", got " + err)
          return
        end
        _sender_ok = true
      end
      _maybe_advance()
      return
    end
    match status
    | let ex: proc.Exited if (ex.exit_code() == 0) and (err.size() == 0) => None
    else
      _fail(
        "round " + _round.string() + " proc " + run_id.string() + " failed: " +
          status.string() + " " + err)
      return
    end
    if (run_id % 10) == 0 then
      let want_rec =
        if (_round == 1) or (_round == 2) then "records 2\n"
        else "records 3\n"
        end
      if not out.contains(want_rec) then
        _fail("round " + _round.string() + " missing " + want_rec + ": " + out)
        return
      end
      _worker_ok = true
    else
      _sender_ok = true
    end
    _maybe_advance()

  fun ref _verify(id: USize, stream: String) =>
    let args: Array[String] val = ["verify"; _ckpt.path; stream]
    match \exhaustive\ _RecSpawn(_h.env, "word_count", args, this, id, false)
    | let p: proc.ProcessMonitor => _worker = p
    | let err: proc.ProcessError => _fail("spawn verifier: " + err.string())
    end

  fun ref _archive_result(id: USize, code: I32, out: String, err: String) ? =>
    let digest = _digest()?
    let path: String = "backup/checkpoint-2-n-" + digest + "/current"
    let image = _FixtureFile.read(_ckpt, "current")?
    if _FixtureFile.read(_root, path)? != image then error end
    let staged = "backup/.incoming.abCD9876/current"
    if (id == 90) or (id == 100) then
      let action = if id == 90 then "saved" else "unchanged" end
      let expected: String = action + " 2 no-marker " + digest + "\n"
      if (code != 0) or (out != expected) or (err != "") then error end
      if id == 90 then
        _archive(100, image)?
      else
        if _FixtureFile.read(_root, staged)? != image then error end
        _archive(110, "damaged")?
      end
    else
      let reason =
        if id == 110 then "invalid checkpoint image"
        else "incompatible checkpoint description"
        end
      let expected: String =
        "Word Count / Input / incoming / checkpoint / read / " + reason + "\n"
      if (code != 1) or (out != "") or (err != expected) then error end
      if id == 110 then
        if _FixtureFile.read(_root, staged)? != "damaged" then error end
        let other = files.FilePath.from(_root, "other", _root.caps)?
        if not other.mkdir() then error end
        _foreign = other
        _start_round(2)
      else
        let other = _foreign as files.FilePath
        if _FixtureFile.read(_root, staged)? !=
          _FixtureFile.read(other, "current")?
        then
          error
        end
        _foreign = None
        _start_round(3)
      end
    end

  fun ref _archive(id: USize, image: String) ? =>
    let root = files.FilePath.from(_root, "backup", _root.caps)?
    let leaf = ".incoming.abCD9876"
    let stage = files.FilePath.from(root, leaf, root.caps)?
    if (not root.mkdir()) or (not stage.mkdir()) then error end
    for file in ["archive.id"; leaf + "/lock"].values() do
      let path = files.FilePath.from(root, file, root.caps)?
      let marker = files.CreateFile(path) as files.File
      marker.dispose()
    end
    _FixtureFile.replace(stage, "current", image)?
    let args: Array[String] val = ["archive"; root.path; leaf; "s-ex"]
    match \exhaustive\ _RecSpawn(_h.env, "word_count", args, this, id, false)
    | let p: proc.ProcessMonitor => _worker = p
    | let err: proc.ProcessError => _fail("spawn archive: " + err.string())
    end

  fun _digest(): String ? =>
    let path = files.FilePath.from(_ckpt, "current", _ckpt.caps)?
    let file = files.OpenFile(path) as files.File
    try
      let size = file.size()
      if size < 32 then error end
      file.seek_start(size - 32)
      let trailer: Array[U8] val = file.read(32)
      if (trailer.size() != 32) or (file.errno() isnt files.FileOK) then
        error
      end
      let text = recover trn String(64) end
      for byte in trailer.values() do
        text.append(
          fmt.Format.int[U8](byte, fmt.FormatHexSmallBare where prec = 2))
      end
      consume text
    else error
    then file.dispose()
    end

  fun ref _maybe_advance() =>
    if (not _worker_ok) or (not _sender_ok) or (not _sink_done) then return end
    match _round
    | 1 =>
      let expected: String =
        _VerifyWords(", 1\n") + "blue, 1\nred, 1\nblue, 2\n"
      if _sink1.clone() != expected then
        _fail("round 1 unexpected sink output: " + _sink1.clone())
        return
      end
      _verify(70, "s-ex")
    | 2 =>
      try
        let other = _foreign as files.FilePath
        _archive(120, _FixtureFile.read(other, "current")?)?
      else _fail("cannot stage other stream")
      end
    | 3 =>
      if _sink3.clone() != "red, 2\n" then
        _fail("round 3 unexpected mid-resume output: " + _sink3.clone())
        return
      end
      _start_round(4)
    | 4 =>
      if _sink4.size() != 0 then
        _fail("round 4 unexpected sink output: " + _sink4.clone())
        return
      end
      _start_round(5)
    | 5 => _start_round(6)
    | 6 => _succeed()
    end

  fun ref _fail(reason: String) =>
    if _stopping or _completed then return end
    _stopping = true
    _h.fail(reason)
    _receiver.shutdown()
    match _worker
    | let p: proc.ProcessMonitor => p.dispose()
    end
    match _sender
    | let p: proc.ProcessMonitor => p.dispose()
    end
    _finish_stopping()

  fun ref _succeed() =>
    if _completed then return end
    _completed = true
    _receiver.shutdown()
    _cleanup_dir()
    _h.complete(true)

  fun ref _finish_stopping() =>
    if (_worker is None) and (_sender is None) and (not _completed) then
      _completed = true
      _cleanup_dir()
      _h.complete(false)
    end

  fun ref _cleanup_dir() =>
    if (_worker is None) and (_sender is None) and (not _cleaned) then
      _cleaned = true
      _root.remove()
    end

  be dispose() =>
    _stopping = true
    _receiver.shutdown()
    match _worker
    | let p: proc.ProcessMonitor => p.dispose()
    end
    match _sender
    | let p: proc.ProcessMonitor => p.dispose()
    end
    _cleanup_dir()

class \nodoc\ iso _TestReplayNoCodecLaunch is pt.UnitTest
  fun name(): String => "integration/recovery/no-codec-launch-failure"

  fun apply(h: pt.TestHelper) ? =>
    let dir = _RecDir.make(files.FileAuth(h.env.root), "fitz-rec-nocodec-")?
    h.long_test(time.Nanos.from_seconds(25))
    let runner = _NoCodecRunner(h, dir)
    h.dispose_when_done(runner)

actor \nodoc\ _NoCodecRunner is (_RecSinkOwner & _RecProcOwner)
  let _h: pt.TestHelper
  let _dir: files.FilePath
  let _receiver: _MultiReceiver
  var _port: U16 = 0
  var _proc: (proc.ProcessMonitor | None) = None
  var _stopping: Bool = false
  var _completed: Bool = false
  var _cleaned: Bool = false

  new create(h: pt.TestHelper, dir: files.FilePath) =>
    _h = h
    _dir = dir
    _receiver = _MultiReceiver(this, net.TCPListenAuth(h.env.root))

  be sink_listened(port: U16) =>
    if _stopping or _completed then return end
    _port = port
    _run(1, "replay-no-codec")

  fun ref _run(id: USize, mode: String) =>
    let args: Array[String] val = [mode; _port.string(); _dir.path]
    match \exhaustive\ _RecSpawn(_h.env, "typed", args, this, id, false)
    | let p: proc.ProcessMonitor => _proc = p
    | let err: proc.ProcessError => _fail("spawn typed: " + err.string())
    end

  be proc_listening(run_id: USize, port: U16) => None
  be sink_received(conn_id: USize, text: String) => None
  be sink_closed(conn_id: USize) => None
  be sink_failed(reason: String) => _fail(reason)

  be proc_done(
    run_id: USize,
    status: _Status,
    out: String,
    err: String,
    overflow: Bool)
  =>
    _proc = None
    if _stopping or _completed then
      _finish_stopping()
      return
    end
    let want = "Typed / Input / config / stage 1 / Sum / missing state codec\n"
    match status
    | let ex: proc.Exited if (ex.exit_code() == 1) and (err == want) and
        (out.size() == 0) and (not overflow)
    =>
      try
        if files.FilePath.from(_dir, "lock")?.exists() then
          _fail("lock file created despite config failure")
          return
        end
      else
        _fail("lock path check failed")
        return
      end
      if run_id == 1 then _run(2, "verify-no-codec")
      else _receiver.verify_unused(_h.env.root)
      end
    else
      _fail("expected missing state codec failure, got " + status.string() +
        " err=" + err)
    end

  be sink_unused_ok() =>
    if _stopping or _completed then return end
    _succeed()

  fun ref _fail(reason: String) =>
    if _stopping or _completed then return end
    _stopping = true
    _h.fail(reason)
    _receiver.shutdown()
    match _proc
    | let p: proc.ProcessMonitor => p.dispose()
    else _finish_stopping()
    end

  fun ref _succeed() =>
    if _completed then return end
    _completed = true
    _receiver.shutdown()
    _cleanup_dir()
    _h.complete(true)

  fun ref _finish_stopping() =>
    if (_proc is None) and (not _completed) then
      _completed = true
      _cleanup_dir()
      _h.complete(false)
    end

  fun ref _cleanup_dir() =>
    if (_proc is None) and (not _cleaned) then
      _cleaned = true
      _dir.remove()
    end

  be dispose() =>
    _stopping = true
    _receiver.shutdown()
    match _proc
    | let p: proc.ProcessMonitor => p.dispose()
    end
    _cleanup_dir()

class \nodoc\ iso _TestRecoverySinkRefused is pt.UnitTest
  fun name(): String => "integration/recovery/sink-refused"

  fun apply(h: pt.TestHelper) ? =>
    let dir = _RecDir.make(files.FileAuth(h.env.root), "fitz-rec-sink-")?
    h.long_test(time.Nanos.from_seconds(25))
    let runner = _SinkRefusedRunner(h, dir)
    h.dispose_when_done(runner)

actor \nodoc\ _SinkRefusedRunner is
  (_RecSinkOwner & _RecClientOwner & _RecProcOwner)
  let _h: pt.TestHelper
  let _dir: files.FilePath
  var _receiver: _MultiReceiver
  var _closed_port: U16 = 0
  var _live_port: U16 = 0
  var _proc: (proc.ProcessMonitor | None) = None
  var _client: (_TestReplayClient | None) = None
  var _stage: USize = 0
  var _stopping: Bool = false
  var _completed: Bool = false
  var _cleaned: Bool = false

  new create(h: pt.TestHelper, dir: files.FilePath) =>
    _h = h
    _dir = dir
    _receiver = _MultiReceiver(this, net.TCPListenAuth(h.env.root))

  be sink_listened(port: U16) =>
    if _stopping or _completed then return end
    if _stage == 0 then
      _closed_port = port
      _stage = 1
      _receiver.close_unused()
    elseif _stage == 2 then
      _live_port = port
      let args: Array[String] val =
        [_live_port.string(); "checkpoint"; _dir.path; "10"; "s-sink"]
      match \exhaustive\ _RecSpawn(_h.env, "word_count", args, this, 2)
      | let p: proc.ProcessMonitor => _proc = p
      | let err: proc.ProcessError => _fail("spawn 2: " + err.string())
      end
    end

  be proc_listening(run_id: USize, port: U16) =>
    if _stopping or _completed or (run_id != 2) then return end
    _client =
      _TestReplayClient(this, net.TCPConnectAuth(_h.env.root), port, run_id)

  be client_resume(run_id: USize, pos: U64, stream_id: String) =>
    if _stopping or _completed or (run_id != 2) then return end
    match _client
    | let c: _TestReplayClient => c.send_msg(_RecMsg.finish(0))
    end

  be client_checkpointed(run_id: USize, pos: U64) => None
  be client_closed(run_id: USize) => None
  be client_failed(run_id: USize, reason: String) => _fail(reason)
  be sink_received(conn_id: USize, text: String) => None
  be sink_closed(conn_id: USize) => None

  be sink_unused_ok() =>
    if _stopping or _completed or (_stage != 1) then return end
    let args: Array[String] val =
      [_closed_port.string(); "checkpoint"; _dir.path; "10"; "s-sink"]
    match \exhaustive\ _RecSpawn(_h.env, "word_count", args, this, 1, false)
    | let p: proc.ProcessMonitor => _proc = p
    | let err: proc.ProcessError => _fail("spawn 1: " + err.string())
    end

  be sink_failed(reason: String) => _fail(reason)

  be proc_done(
    run_id: USize,
    status: _Status,
    out: String,
    err: String,
    overflow: Bool)
  =>
    _proc = None
    if _stopping or _completed then
      _finish_stopping()
      return
    end
    match _client = None
    | let c: _TestReplayClient => c.close_client()
    end
    match run_id
    | 1 =>
      let want = "setup / sink connection failed"
      match status
      | let ex: proc.Exited if (ex.exit_code() == 1) and
          err.contains(want) and (out.size() == 0)
      =>
        _stage = 2
        _receiver = _MultiReceiver(this, net.TCPListenAuth(_h.env.root))
      else _fail("run 1 expected sink failure, got " + status.string() +
        " out=" + out + " err=" + err)
      end
    | 2 =>
      match status
      | let ex: proc.Exited if (ex.exit_code() == 0) and
          (err.size() == 0) and (not overflow) and out.contains("records 0\n")
      =>
        _succeed()
      else _fail("run 2 failed after pre-accept cleanup: " + err)
      end
    end

  fun ref _fail(reason: String) =>
    if _stopping or _completed then return end
    _stopping = true
    _h.fail(reason)
    _receiver.shutdown()
    match _client = None
    | let c: _TestReplayClient => c.close_client()
    end
    match _proc
    | let p: proc.ProcessMonitor => p.dispose()
    else _finish_stopping()
    end

  fun ref _succeed() =>
    if _completed then return end
    _completed = true
    _receiver.shutdown()
    match _client = None
    | let c: _TestReplayClient => c.close_client()
    end
    _cleanup_dir()
    _h.complete(true)

  fun ref _finish_stopping() =>
    if (_proc is None) and (not _completed) then
      _completed = true
      _cleanup_dir()
      _h.complete(false)
    end

  fun ref _cleanup_dir() =>
    if (_proc is None) and (not _cleaned) then
      _cleaned = true
      _dir.remove()
    end

  be dispose() =>
    _stopping = true
    _receiver.shutdown()
    match _client = None
    | let c: _TestReplayClient => c.close_client()
    end
    match _proc
    | let p: proc.ProcessMonitor => p.dispose()
    end
    _cleanup_dir()

class \nodoc\ iso _TestReplaySenderFraming is pt.UnitTest
  let _binary: Bool

  new iso create(binary: Bool = false) => _binary = binary

  fun name(): String =>
    "integration/recovery/replay-sender-framing" +
      if _binary then "/u32-be" else "" end

  fun apply(h: pt.TestHelper) ? =>
    let auth = files.FileAuth(h.env.root)
    let root = _RecDir.make(auth, "fitz-rec-fmt-")?
    let runner =
      try
        let ckpt1 = files.FilePath.from(root, "ckpt1", root.caps)?
        h.assert_true(ckpt1.mkdir())
        let ckpt2 = files.FilePath.from(root, "ckpt2", root.caps)?
        h.assert_true(ckpt2.mkdir())
        let empty_f = files.FilePath.from(root, "empty.txt", root.caps)?
        let fe = files.CreateFile(empty_f) as files.File
        fe.dispose()
        let mixed_f = files.FilePath.from(root, "mixed.txt", root.caps)?
        let fm = files.CreateFile(mixed_f) as files.File
        if _binary then
          // The third header starts two bytes before a 64 KiB read boundary.
          h.assert_true(fm.write("\x00\x00\x00\x00"))
          h.assert_true(fm.write(String.from_array([0; 0; 255; 246])))
          h.assert_true(fm.write(recover val Array[U8].init(' ', 65_523) end))
          h.assert_true(fm.write("big"))
          h.assert_true(fm.write("\x00\x10\x00\x00"))
          let pad = recover val Array[U8].init(' ', 1_048_571) end
          h.assert_true(fm.write(pad))
          let suffix: Array[U8] val = ['a'; 10; 'b'; 0; 255]
          h.assert_true(fm.write(suffix))
          h.assert_true(fm.write("\x00\x00\x00\x03big"))
          h.assert_true(fm.write("\x00\x00\x00\x00\x00\x00\x00\x00"))
          h.assert_true(fm.write("\x00\x00\x00\x04tail"))
        else
          let spaces = recover val Array[U8].init(' ', 70_000) end
          h.assert_true(fm.write("\n"))
          h.assert_true(fm.write(spaces))
          h.assert_true(fm.write("big\ntail"))
        end
        fm.dispose()
        let over_f = files.FilePath.from(root, "over.txt", root.caps)?
        let fo = files.CreateFile(over_f) as files.File
        if _binary then
          h.assert_true(fo.write("\x00\x10\x00\x01"))
        else
          let chunk = recover val Array[U8].init('a', 65_536) end
          var k: USize = 0
          while k < 16 do
            h.assert_true(fo.write(chunk))
            k = k + 1
          end
          h.assert_true(fo.write("x\n"))
        end
        fo.dispose()
        _SenderFramingRunner(
          h, root, ckpt1, ckpt2, empty_f, mixed_f, over_f, _binary)
      else
        root.remove()
        error
      end
    h.long_test(time.Nanos.from_seconds(30))
    h.dispose_when_done(runner)

actor \nodoc\ _SenderFramingRunner is (_RecSinkOwner & _RecProcOwner)
  let _h: pt.TestHelper
  let _root: files.FilePath
  let _ckpt1: files.FilePath
  let _ckpt2: files.FilePath
  let _empty: files.FilePath
  let _mixed: files.FilePath
  let _over: files.FilePath
  let _binary: Bool
  let _receiver: _MultiReceiver
  var _sink_port: U16 = 0
  var _worker: (proc.ProcessMonitor | None) = None
  var _sender: (proc.ProcessMonitor | None) = None
  var _round: USize = 0
  var _worker_ok: Bool = false
  var _sender_ok: Bool = false
  var _sink_done: Bool = false
  embed _sink1: String ref = String
  embed _sink2: String ref = String
  var _stopping: Bool = false
  var _completed: Bool = false
  var _cleaned: Bool = false

  new create(
    h: pt.TestHelper,
    root: files.FilePath,
    ckpt1: files.FilePath,
    ckpt2: files.FilePath,
    empty_f: files.FilePath,
    mixed_f: files.FilePath,
    over_f: files.FilePath,
    binary: Bool)
  =>
    _h = h
    _root = root
    _ckpt1 = ckpt1
    _ckpt2 = ckpt2
    _empty = empty_f
    _mixed = mixed_f
    _over = over_f
    _binary = binary
    _receiver = _MultiReceiver(this, net.TCPListenAuth(h.env.root))

  be sink_listened(port: U16) =>
    if _stopping or _completed then return end
    _sink_port = port
    _start_round(1)

  fun ref _start_round(round: USize) =>
    _round = round
    _worker_ok = false
    _sender_ok = false
    _sink_done = false
    if round >= 3 then
      if round > 3 then
        try
          let suffix =
            match round
            | 4 => "\x00"
            | 5 => "\x00\x00"
            | 6 => "\x00\x00\x00"
            | 7 => "\x00\x00\x00\x02x"
            else "\x00\x00\x00\x02"
            end
          let path =
            files.FilePath.from(_root, "bad-" + round.string(), _root.caps)?
          let f = files.CreateFile(path) as files.File
          _h.assert_true(f.write("\x00\x00\x00\x01a" + suffix))
          f.dispose()
          _send_file(path.path, 9001)
        else
          _fail("cannot create truncated input")
        end
      else
        _send_file(_over.path, 9001)
      end
      return
    end
    let dir = if round == 1 then _ckpt1.path else _ckpt2.path end
    let args: Array[String] val =
      [_sink_port.string(); "checkpoint"; dir; "2"; "s-fmt"]
    match \exhaustive\ _RecSpawn(_h.env, "word_count", args, this, round * 10)
    | let p: proc.ProcessMonitor => _worker = p
    | let err: proc.ProcessError => _fail("spawn worker: " + err.string())
    end

  be proc_listening(run_id: USize, port: U16) =>
    if _stopping or _completed or (run_id != (_round * 10)) then return end
    let file_path = if _round == 1 then _empty.path else _mixed.path end
    _send_file(file_path, port)

  fun ref _send_file(file_path: String, port: U16) =>
    let args: Array[String] val =
      if _binary then
        ["127.0.0.1"; port.string(); file_path; "s-fmt"; "u32-be"]
      else
        ["127.0.0.1"; port.string(); file_path; "s-fmt"]
      end
    match \exhaustive\
      _RecSpawn(_h.env, "replay_sender", args, this, (_round * 10) + 1, false)
    | let p: proc.ProcessMonitor => _sender = p
    | let err: proc.ProcessError => _fail("spawn sender: " + err.string())
    end

  be sink_received(conn_id: USize, text: String) =>
    if _stopping or _completed then return end
    match conn_id
    | 1 => _sink1.append(text)
    | 2 => _sink2.append(text)
    end

  be sink_closed(conn_id: USize) =>
    if _stopping or _completed or (conn_id != _round) then return end
    _sink_done = true
    _maybe_advance()

  be sink_unused_ok() => None
  be sink_failed(reason: String) => _fail(reason)

  be proc_done(
    run_id: USize,
    status: _Status,
    out: String,
    err: String,
    overflow: Bool)
  =>
    if (run_id % 10) == 0 then _worker = None else _sender = None end
    if _stopping or _completed then
      _finish_stopping()
      return
    end
    if _round >= 3 then
      let want =
        if _round == 3 then "replay_sender: frame exceeds 1 MiB limit\n"
        else "replay_sender: truncated frame\n"
        end
      match status
      | let ex: proc.Exited if (ex.exit_code() == 1) and (err == want) and
        (out == "") and (not overflow)
      =>
        if _binary and (_round < 8) then _start_round(_round + 1)
        else _succeed()
        end
      else
        _fail("round " + _round.string() + " expected " + want + "got " + err)
      end
      return
    end
    match status
    | let ex: proc.Exited if (ex.exit_code() == 0) and
        (err.size() == 0) and (not overflow)
    => None
    else
      _fail("round " + _round.string() + " failed: " + status.string() +
        " " + err)
      return
    end
    if (run_id % 10) == 0 then
      let want_rec =
        if _round == 1 then "records 0\n"
        elseif _binary then "records 7\n"
        else "records 3\n"
        end
      if not out.contains(want_rec) then
        _fail("round " + _round.string() + " missing " + want_rec)
        return
      end
      _worker_ok = true
    else
      _sender_ok = true
    end
    _maybe_advance()

  fun ref _maybe_advance() =>
    if (not _worker_ok) or (not _sender_ok) or (not _sink_done) then return end
    match _round
    | 1 =>
      if _sink1.size() != 0 then
        _fail("empty file produced sink output: " + _sink1.clone())
        return
      end
      _start_round(2)
    | 2 =>
      let expected: String val =
        if _binary then
          "big, 1\na, 1\nb" + String.from_array([0; 255]) +
            ", 1\nbig, 2\ntail, 1\n"
        else
          "big, 1\ntail, 1\n"
        end
      if _sink2.clone() != expected then
        _fail("mixed file unexpected sink output: " + _sink2.clone())
        return
      end
      _start_round(3)
    end

  fun ref _fail(reason: String) =>
    if _stopping or _completed then return end
    _stopping = true
    _h.fail(reason)
    _receiver.shutdown()
    match _worker
    | let p: proc.ProcessMonitor => p.dispose()
    end
    match _sender
    | let p: proc.ProcessMonitor => p.dispose()
    end
    _finish_stopping()

  fun ref _succeed() =>
    if _completed then return end
    _completed = true
    _receiver.shutdown()
    _cleanup_dir()
    _h.complete(true)

  fun ref _finish_stopping() =>
    if (_worker is None) and (_sender is None) and (not _completed) then
      _completed = true
      _cleanup_dir()
      _h.complete(false)
    end

  fun ref _cleanup_dir() =>
    if (_worker is None) and (_sender is None) and (not _cleaned) then
      _cleaned = true
      _root.remove()
    end

  be dispose() =>
    _stopping = true
    _receiver.shutdown()
    match _worker
    | let p: proc.ProcessMonitor => p.dispose()
    end
    match _sender
    | let p: proc.ProcessMonitor => p.dispose()
    end
    _cleanup_dir()

primitive \nodoc\ _CorruptDigest
  fun apply(dir: files.FilePath, name: String = "current"): Bool =>
    try
      let cur = files.FilePath.from(dir, name, dir.caps)?
      let f = files.File(cur)
      if f.errno() isnt files.FileOK then return false end
      let size = f.size()
      if (f.errno() isnt files.FileOK) or (size < 32) then
        f.dispose()
        return false
      end
      try
        f.seek_start(size - 1)
        let last = f.read(1)
        if (f.errno() isnt files.FileOK) or (last.size() != 1) then error end
        let flipped: U8 = last(0)? xor 0xff
        f.seek_start(size - 1)
        if (f.errno() isnt files.FileOK) or
          (not f.write(recover val [flipped] end))
        then
          error
        end
        f.sync()
        f.errno() is files.FileOK
      else false
      then f.dispose()
      end
    else false
    end
