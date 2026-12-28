use files = "files"
use net = "net"
use proc = "process"
use pt = "pony_test"
use time = "time"

class \nodoc\ iso _TestCommittedProcess is pt.UnitTest
  let _first: String

  new iso create(first: String) => _first = first

  fun name(): String => "integration/committed/" + _first

  fun apply(h: pt.TestHelper) ? =>
    let auth = files.FileAuth(h.env.root)
    let helper = files.FilePath(auth, h.env.args(0)?)
    let dir = files.FilePath.mkdtemp(auth, "/tmp/fitz-committed-")?
    h.long_test(time.Nanos.from_seconds(45))
    h.dispose_when_done(_CommittedProcess(h, helper, dir, _first))

actor \nodoc\ _CommittedProcess is
  (_RecProcOwner & _RecClientOwner & _PairDeadline & net.TCPListenerActor)
  let _h: pt.TestHelper
  let _helper: files.FilePath
  let _dir: files.FilePath
  let _timers: time.Timers = time.Timers
  var _occupied: net.TCPListener = net.TCPListener.none()
  var _stage: String
  let _expected_path: String
  var _snapshots: String = ""
  var _server: (proc.ProcessMonitor | None) = None
  var _worker: (proc.ProcessMonitor | None) = None
  var _reader: (proc.ProcessMonitor | None) = None
  var _source: (_TestReplayClient | None) = None
  var _listening: String = ""
  var _bound: String = ""
  var _resumed: Bool = false
  var _acks: String = ""
  var _problem: (String | None) = None
  var _uncertain: Bool = false
  var _done: Bool = false

  new create(
    h: pt.TestHelper,
    helper: files.FilePath,
    dir: files.FilePath,
    first: String)
  =>
    _h = h
    _helper = helper
    _dir = dir
    _stage = first
    _expected_path =
      match first
      | "genesis" => " genesis first restart again"
      | "partial" => " partial replace"
      | "bind" => " reopen"
      else ""
      end
    _timers(time.Timer(_PairAlarm(this), time.Nanos.from_seconds(35)))
    if first == "bind" then
      _occupied =
        net.TCPListener(
          net.TCPListenAuth(h.env.root), "127.0.0.1", "0", this, net.IP4)
    else _start()
    end

  fun ref _listener(): net.TCPListener => _occupied

  fun ref _on_listening() =>
    if _done then _occupied.close() else _start() end

  fun ref _on_accept(fd: U32): net.TCPConnectionActor ? => error

  fun ref _on_listen_failure() => _fail("cannot reserve input port")

  fun ref _start() =>
    _listening = ""
    _bound = ""
    _resumed = false
    _acks = ""
    if _stage == "lineage" then _spawn(2, "run:lineage:1")
    else _spawn(1, "serve:" + _stage)
    end

  fun ref _spawn(role: USize, mode: String) =>
    let notify = _RecProcNotify(this, role, role != 3)
    match \exhaustive\
      _StorageProc.start(
        _h.env, _helper, "committed-" + mode, _dir, consume notify)
    | let p: proc.ProcessMonitor =>
      match role
      | 1 => _server = p
      | 2 => _worker = p
      | 3 => _reader = p
      end
      p.done_writing()
    | let e: proc.ProcessError => _fail("cannot start " + mode)
    end

  be proc_listening(run_id: USize, port: U16) =>
    if _done or (_problem isnt None) then return end
    let line: String = "listening 127.0.0.1 " + port.string() + "\n"
    if port == 0 then
      _fail("unbound port")
    elseif (run_id == 1) and (_listening == "") then
      _listening = line
      let extra: String =
        if _stage == "bind" then ":" + _occupied.local_address().port().string()
        else ""
        end
      _spawn(2, "run:" + _stage + ":" + port.string() + extra)
    elseif (run_id == 2) and (_bound == "") and (not _refused()) then
      _bound = line
      let auth = net.TCPConnectAuth(_h.env.root)
      _source = _TestReplayClient(this, auth, port, 2)
    else _fail("unexpected listener")
    end

  fun _refused(): Bool =>
    (_stage == "lineage") or (_stage == "mismatch") or (_stage == "bind")

  be client_resume(run_id: USize, pos: U64, stream_id: String) =>
    if _done or (_problem isnt None) then return end
    let expected: U64 =
      match _stage
      | "restart" => 5
      | "again" => 7
      | "replace" => 2
      else 0
      end
    if _resumed or (pos != expected) or (stream_id != "s1") then
      _fail("unexpected RESUME " + pos.string() + " " + stream_id)
      return
    end
    _resumed = true
    try
      let c = _source as _TestReplayClient
      let inputs: Array[String] val =
        match _stage
        | "first" => [""; ""; "a01b"; "0"; "b"]
        | "restart" => ["c"; "d"]
        | "partial" => ["b"; "c"]
        | "replace" => ["r"]
        else []
        end
      for (i, text) in inputs.pairs() do
        c.send_msg(_RecMsg.data(pos + i.u64() + 1, text)?)
      end
      // Require the periodic checkpoint before the next input or END.
      if (_stage != "restart") and (_stage != "partial") then
        c.send_msg(_RecMsg.finish(pos + inputs.size().u64()))
        if _stage == "first" then c.end_writes() end
      end
    else _fail("cannot send input")
    end

  be client_checkpointed(run_id: USize, pos: U64) =>
    if _done or (_problem isnt None) then return end
    _acks = _acks + " " + pos.string()
    if (not _resumed) or (not _expected_acks().at(_acks)) then
      _fail("unexpected ACKs" + _acks)
      return
    end
    try
      let c = _source as _TestReplayClient
      if _stage == "restart" then c.send_msg(_RecMsg.finish(7))
      elseif _stage == "partial" then c.send_msg(_RecMsg.data(3, "a!")?)
      end
    else _fail("cannot continue")
    end

  fun _expected_acks(): String =>
    match _stage
    | "first" => " 2 4 5"
    | "restart" => " 7"
    | "partial" => " 2"
    | "replace" => " 3"
    else ""
    end

  be client_closed(run_id: USize) =>
    _source = None
    if (not _resumed) or (_acks != _expected_acks()) then
      _fail("incomplete replay, ACKs" + _acks)
    else _advance(false)
    end

  be client_failed(run_id: USize, reason: String) =>
    _source = None
    _fail(reason)

  fun _expected(role: USize): (String, String) =>
    if role == 3 then return (_CommittedTrace(_stage), "") end
    if role == 1 then
      match _stage
      | "bind" | "partial" => (_listening, "receiver / connection lost\n")
      | "mismatch" => (_listening, "receiver / fence / mismatch\n")
      else (_listening + "confirmed\n", "")
      end
    else
      let ready = _bound + "ready\n"
      match _stage
      | "bind" => ("", "worker / setup / listen failed\n")
      | "lineage" =>
        ("", "worker / checkpoint / storage / output lineage mismatch\n")
      | "mismatch" =>
        ("", "worker / output / hello / receiver rejected / mismatch\n")
      | "partial" =>
        (ready, "worker / stage 1 / FailSplit / iterator failed\n")
      | "genesis" | "reopen" => (ready + "records 0\n", "")
      | "first" => (ready + "records 5\n", "")
      | "replace" => (ready + "records 3\n", "")
      else (ready + "records 7\n", "")
      end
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
    | 3 => _reader = None
    end
    match status
    | let e: proc.ProcessError if e.error_type is proc.WaitpidError =>
      _uncertain = true
    end
    if _problem is None then
      (let stdout, let stderr) = _expected(run_id)
      let code: I32 = if stderr == "" then 0 else 1 end
      match status
      | let ex: proc.Exited if (ex.exit_code() == code) and
        (out == stdout) and (err == stderr) and (not overflow) => None
      else
        _fail("unexpected result " + run_id.string() + "\n" + out + err)
        return
      end
    end
    _advance(run_id == 3)

  fun ref _advance(checked: Bool) =>
    if _done or (_server isnt None) or (_worker isnt None) or
      (_reader isnt None) or (_source isnt None)
    then
      return
    end
    if (_problem is None) and (_stage == "bind") then
      _stage = "reopen"
      _start()
      return
    end
    if (_problem is None) and (not _refused()) then
      if not checked then
        if not _resumed then
          _fail("missing sender")
        else
          _spawn(3, "read:" + _stage)
        end
        return
      end
      _snapshots = _snapshots + " " + _stage
      let next =
        match _stage
        | "genesis" => "first"
        | "first" => "restart"
        | "restart" => "again"
        | "partial" => "replace"
        end
      match next
      | let stage: String =>
        _stage = stage
        _start()
        return
      end
    end
    if (_problem is None) and (_snapshots != _expected_path) then
      _problem = "incomplete snapshot sequence" + _snapshots
    end
    _done = true
    if (_stage == "bind") or (_stage == "reopen") then _occupied.close() end
    _timers.dispose()
    if _uncertain then _h.fail("cleanup uncertain for " + _dir.path)
    elseif not _dir.remove() then _h.fail("cannot remove " + _dir.path)
    end
    match _problem
    | let reason: String => _h.fail(_stage + " / " + reason)
    end
    _h.complete((_problem is None) and (not _uncertain))

  fun ref _fail(reason: String) =>
    if _done or (_problem isnt None) then return end
    _problem = reason
    match _source = None
    | let c: _TestReplayClient => c.close_client()
    end
    match _server
    | let s: proc.ProcessMonitor => s.dispose()
    end
    match _worker
    | let w: proc.ProcessMonitor => w.dispose()
    end
    match _reader
    | let r: proc.ProcessMonitor => r.dispose()
    end
    _advance(false)

  be dispose() => _fail("timeout")
  be alarm_failed() => _fail("timer failure")

primitive \nodoc\ _CommittedTrace
  fun apply(stage: String): String =>
    let first =
      "interval 2 1 2 0\ninterval 2 2 4 5\nrecord 1 3 1=a\n" +
        "record 2 3 2=\nrecord 3 3 3=\nrecord 4 3 4=b\nrecord 5 4 1=\n" +
        "interval 2 3 5 1\nrecord 1 5 1=b\n"
    let partial = "interval 1 1 2 2\nrecord 1 1 1=b\nrecord 2 2 1=c\n"
    match stage
    | "genesis" | "reopen" => "head 0\nend\n"
    | "first" => "head 5\n" + first + "end\n"
    | "partial" => "head 2\n" + partial + "end\n"
    | "replace" =>
      "head 3\n" + partial + "interval 2 2 3 1\nrecord 1 3 1=r\nend\n"
    else
      "head 7\n" + first +
        "interval 3 4 7 2\nrecord 1 6 1=c\nrecord 2 7 1=d\nend\n"
    end
