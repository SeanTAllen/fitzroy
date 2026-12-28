use files = "files"
use proc = "process"
use pt = "pony_test"
use time = "time"

class \nodoc\ iso _TestReceiverPair is pt.UnitTest
  let _mode: String

  new iso create(mode: String) => _mode = mode

  fun name(): String => "integration/receiver/" + _mode

  fun apply(h: pt.TestHelper) ? =>
    let auth = files.FileAuth(h.env.root)
    let helper = files.FilePath(auth, h.env.args(0)?)
    let dir = files.FilePath.mkdtemp(auth, "/tmp/fitz-pair-")?
    h.long_test(time.Nanos.from_seconds(30))
    h.dispose_when_done(_ReceiverRun(h, helper, dir, _mode))

actor \nodoc\ _ReceiverRun is (_Observer & _StepSink)
  let _h: pt.TestHelper
  let _helper: files.FilePath
  let _dir: files.FilePath
  let _timers: time.Timers = time.Timers
  var _pair: _ReceiverPair
  var _done: Bool = false

  new create(
    h: pt.TestHelper,
    helper: files.FilePath,
    dir: files.FilePath,
    mode: String)
  =>
    _h = h
    _helper = helper
    _dir = dir
    _pair = _ReceiverPair(mode)
    _timers(time.Timer(_PairAlarm(this), time.Nanos.from_seconds(20)))
    _start()

  fun ref _start() =>
    let mode: String = "receiver-serve-" + _pair.mode
    match \exhaustive\
      _StorageProc.start(_h.env, _helper, mode, _dir, _Capture(this))
    | let server: proc.ProcessMonitor => _pair.server = _PairMonitor(server)
    | let err: proc.ProcessError =>
      _pair.fail("receiver launch failed " + err.string())
      _settle()
    end

  be output(prefix: String) =>
    if _done then return end
    match _pair.output(prefix)
    | let port: U16 =>
      let mode: String = "receiver-peer-" + _pair.mode + "-" + port.string()
      let ready = if _pair.mode == "cancel" then "state\n" end
      let capture = _StepCapture(this, _pair.mode, ready)
      match \exhaustive\
        _StorageProc.start(_h.env, _helper, mode, _dir, consume capture)
      | let peer: proc.ProcessMonitor => _pair.peer = _PairMonitor(peer)
      | let err: proc.ProcessError =>
        _pair.fail("peer launch failed " + err.string())
      end
    end

  be step_ready(tag_name: String, line: String) =>
    if _done or (_pair.mode != "cancel") then return end
    match _pair.server
    | let server: _PairProcess => server.done_writing()
    end

  be step_done(
    tag_name: String,
    status: _Status,
    out: String,
    err: String,
    overflow: Bool)
  =>
    if _done then return end
    _pair.finished(false, status, out, err, overflow)
    _settle()

  be finished(status: _Status, out: String, err: String, overflow: Bool) =>
    if _done then return end
    _pair.finished(true, status, out, err, overflow)
    _settle()

  be dispose() => _stop("process deadline exceeded")

  be alarm_failed() => _stop("process timer failed")

  fun ref _stop(reason: String) =>
    if _done then return end
    _pair.fail(reason)
    _settle()

  fun ref _settle() =>
    if _pair.active() then return end
    if (_pair.problem is None) and (not _pair.uncertain) then
      let next =
        match _pair.mode
        | "vote" => "resolve"
        | "save" => "publish"
        | "unsaved" => "abandon"
        end
      // Wait for both processes to exit before reopening the same ledger.
      match next
      | let mode: String =>
        _pair = _ReceiverPair(mode, _pair.mode)
        _start()
        return
      end
    end
    match _pair.mode
    | "vote" | "save" | "unsaved" => _pair.fail("missing restart")
    end
    _done = true
    _timers.dispose()
    match _pair.problem
    | let reason: String => _h.fail(_pair.mode + " " + reason)
    end
    if _pair.uncertain then
      _h.fail("cleanup uncertain for " + _dir.path)
    elseif not _dir.remove() then
      _h.fail("cannot remove " + _dir.path)
    end
    _h.complete((_pair.problem is None) and (not _pair.uncertain))

class \nodoc\ iso _PairAlarm is time.TimerNotify
  let _run: _PairDeadline

  new iso create(run: _PairDeadline) => _run = run

  fun ref apply(timer: time.Timer, count: U64): Bool =>
    _run.dispose()
    false

  fun ref cancel(timer: time.Timer) => _run.alarm_failed()
