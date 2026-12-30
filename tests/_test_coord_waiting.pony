use bp = "backpressure"
use files = "files"
use net = "net"
use proc = "process"
use pt = "pony_test"
use time = "time"

class \nodoc\ iso _TestWaitingConnector is pt.UnitTest
  fun name(): String => "integration/coord/status-waiting"

  fun apply(h: pt.TestHelper) ? =>
    let root = _RecDir.make(files.FileAuth(h.env.root), "fitz-wait-")?
    h.long_test(time.Nanos.from_seconds(25))
    h.dispose_when_done(_WaitingConnector(h, root))

// Hold the peer greeting until the connector answers the status queries.
actor \nodoc\ _WaitingConnector is (_Observer & _ReceiverOwner & _StatusProbe)
  let _h: pt.TestHelper
  let _root: files.FilePath
  let _peer: _Receiver
  var _worker: (proc.ProcessMonitor | None) = None
  var _port: String = ""
  var _connected: Bool = false
  var _checks: (_StatusChecks | None) = None
  var _checked: Bool = false
  var _stopped: Bool = false

  new create(h: pt.TestHelper, root: files.FilePath) =>
    _h = h
    _root = root
    _peer = _Receiver(this, net.TCPListenAuth(h.env.root), true)

  be listened(port: U16) =>
    if _stopped then return end
    let env = _h.env
    let dir = try files.Path.dir(env.args(0)?) else "" end
    let path =
      files.FilePath(
        files.FileAuth(env.root), files.Path.join(dir, "word_count"))
    let args: Array[String] val =
      [ path.path; "1"; "checkpoint"; _root.path; "1"; "ledger"; "connect"
        port.string(); "status"; "0"; "--ponymaxthreads=1" ]
    match \exhaustive\ proc.StartProcess(
      proc.StartProcessAuth(env.root),
      bp.ApplyReleaseBackpressureAuth(env.root),
      _Capture(this where lines = 1),
      path,
      args,
      [])
    | let worker: proc.ProcessMonitor => _worker = worker
    | let err: proc.ProcessError => _fail(err.string())
    end

  be output(prefix: String) =>
    try
      (_port, _) = _StatusAddress(prefix)?
      _start()
    else _fail("expected status address")
    end

  be receiver_ready() =>
    _connected = true
    _start()

  fun ref _start() =>
    if _stopped or (not _connected) or (_port == "") then return end
    let checks = _StatusChecks.connector_waiting(_port)
    _checks = checks
    if not checks.start_next(this, _h.env.root) then _fail("no queries") end

  be status_received() =>
    if _stopped then return end
    match _checks
    | let checks: _StatusChecks =>
      if checks.start_next(this, _h.env.root) then return end
      _checked = true
      _peer.shutdown()
    else _fail("unexpected status reply")
    end

  be failed(reason: String) => _fail(reason)
  be received(bytes: String) => _fail("unexpected peer data")
  be receiver_closed() => None

  be finished(status: _Status, out: String, err: String, overflow: Bool) =>
    _worker = None
    let ok =
      match status
      | let e: proc.Exited =>
        _checked and (not overflow) and (e.exit_code() == 1) and
          (out == ("status 127.0.0.1 " + _port + "\n")) and
          err.contains("peer / connection lost")
      else false
      end
    if not (_stopped or ok) then
      _h.fail(status.string() + " stdout " + out + " stderr " + err)
    end
    _finish(ok and (not _stopped))

  fun ref _fail(reason: String) =>
    if _stopped then return end
    _h.fail(reason)
    _stop()

  be dispose() => _stop()

  fun ref _stop() =>
    if _stopped then return end
    _stopped = true
    match _worker
    | let p: proc.ProcessMonitor => p.dispose()
    else _finish(false)
    end

  fun ref _finish(ok: Bool) =>
    _stopped = true
    _peer.shutdown()
    _h.complete(_root.remove() and ok)
