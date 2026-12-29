use bp = "backpressure"
use files = "files"
use proc = "process"
use time = "time"

primitive \nodoc\ _Success
primitive \nodoc\ _Missing
primitive \nodoc\ _EarlyExit
primitive \nodoc\ _BadExit
primitive \nodoc\ _Mismatch
primitive \nodoc\ _Overflow
primitive \nodoc\ _StartupTimeout
primitive \nodoc\ _RunTimeout

type _Outcome is
  ( _Success | _Missing | _EarlyExit | _BadExit | _Mismatch | _Overflow
    | _StartupTimeout | _RunTimeout | proc.ProcessError )

type _Status is (proc.ProcessExitStatus | proc.ProcessError)
type _Report is {(_Outcome, String, String, _Status)} val

actor \nodoc\ _Worker
  let _timers: time.Timers = time.Timers
  let _report: _Report
  var _child: (proc.ProcessMonitor | None) = None
  var _deadline: (time.Timer tag | None) = None
  var _timeout: (_StartupTimeout | _RunTimeout | None) = None
  var _ready: Bool = false
  let _run_timeout: U64

  new create(
    env: Env,
    path: files.FilePath,
    arguments: Array[String] val,
    startup_timeout: U64,
    run_timeout: U64,
    report: _Report,
    stop_after_output: Bool = false,
    dir: (files.FilePath | None) = None,
    stdout_limit: USize = 4096)
  =>
    _report = report
    _run_timeout = run_timeout
    let args: Array[String] val =
      recover val
        Array[String](arguments.size() + 2)
          .> push(path.path)
          .> append(arguments)
          .> push("--ponymaxthreads=1")
      end
    let started =
      proc.StartProcess(
        proc.StartProcessAuth(env.root),
        bp.ApplyReleaseBackpressureAuth(env.root),
        _Capture(this, stop_after_output where stdout_limit = stdout_limit),
        path,
        args,
        [] where wdir = dir)
    match \exhaustive\ started
    | let child: proc.ProcessMonitor =>
      _child = child
      _arm(startup_timeout)
    | let err: proc.ProcessError =>
      if err.error_type is proc.ExecutableNotFound then
        _report(_Missing, "", "", err)
      else
        _report(err, "", "", err)
      end
    end

  fun ref _arm(delay: U64) =>
    match _deadline
    | let previous: time.Timer tag => _timers.cancel(previous)
    end
    let next = time.Timer(_Deadline(this), delay)
    _deadline = next
    _timers(consume next)

  be output(prefix: String) =>
    if _ready or (not prefix.at("ready\n")) then return end
    if (_timeout isnt None) or (_deadline is None) then return end
    match _child
    | let child: proc.ProcessMonitor =>
      _ready = true
      _arm(_run_timeout)
      child.write("hello\n")
      child.done_writing()
    end

  be expired(timer: time.Timer tag) =>
    // A cancelled startup deadline can already be in the mailbox.
    if timer is _deadline then
      _timeout = if _ready then _RunTimeout else _StartupTimeout end
      dispose()
    end

  be dispose() =>
    _deadline = None
    _timers.dispose()
    match _child
    | let child: proc.ProcessMonitor => child.dispose()
    end

  be finished(
    status: _Status,
    out: String,
    err: String,
    overflow: Bool)
  =>
    _child = None
    _deadline = None
    _timers.dispose()
    let result: _Outcome =
      match \exhaustive\ status
      | let e: proc.ProcessError => e
      | let s: proc.ProcessExitStatus =>
        if _timeout is _RunTimeout then _RunTimeout
        elseif _timeout is _StartupTimeout then _StartupTimeout
        elseif not _ready then _EarlyExit
        elseif s != proc.Exited(0) then _BadExit
        elseif overflow then _Overflow
        elseif (out != "ready\nhello\n") or (err != "drained\n") then _Mismatch
        else _Success
        end
      end
    _report(result, out, err, status)

class \nodoc\ iso _Deadline is time.TimerNotify
  let _worker: _Worker

  new iso create(worker: _Worker) => _worker = worker

  fun ref apply(timer: time.Timer, count: U64): Bool =>
    _worker.expired(timer)
    false

class \nodoc\ iso _Capture is proc.ProcessNotify
  let _worker: _Observer
  embed _out: _Transcript
  embed _err: _Transcript = _Transcript
  embed _completion: _Completion = _Completion
  let _stop_after_output: Bool
  let _lines: USize

  new iso create(
    worker: _Observer,
    stop_after_output: Bool = false,
    lines: USize = 2,
    stdout_limit: USize = 4096)
  =>
    _out = _Transcript(stdout_limit)
    _lines = lines
    _worker = worker
    _stop_after_output = stop_after_output

  fun ref stdout(process: proc.ProcessMonitor ref, data: Array[U8] iso) =>
    match _out.startup(consume data, _lines)
    | let prefix: String => _worker.output(prefix)
    end
    _check_stop(process)

  fun ref stderr(process: proc.ProcessMonitor ref, data: Array[U8] iso) =>
    _err.append(consume data)
    _check_stop(process)

  fun _check_stop(process: proc.ProcessMonitor ref) =>
    if _stop_after_output and _out.starts_with("ready\nhello\n") and
      _err.starts_with("drained\n")
    then
      process.dispose()
    end

  fun ref failed(process: proc.ProcessMonitor ref, err: proc.ProcessError) =>
    match _completion.failed(err)
    | let terminal: proc.ProcessError => _finish(terminal)
    end

  fun ref dispose(
    process: proc.ProcessMonitor ref,
    status: proc.ProcessExitStatus)
  =>
    _finish(_completion.exited(status))

  fun _finish(status: _Status) =>
    _worker.finished(
      status,
      _out.string(),
      _err.string(),
      _out.overflow() or _err.overflow())
