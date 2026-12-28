use files = "files"
use proc = "process"
use pt = "pony_test"
use time = "time"

class \nodoc\ iso _TestCommittedCrash is pt.UnitTest
  let _replies: Bool

  new iso create(replies: Bool) => _replies = replies

  fun name(): String =>
    if _replies then "integration/committed-crash/replies"
    else "integration/committed-crash/publication"
    end

  fun apply(h: pt.TestHelper) ? =>
    let root = _RecDir.make(files.FileAuth(h.env.root), "fitz-publication-")?
    h.long_test(time.Nanos.from_seconds(60))
    h.dispose_when_done(_PublicationRun(h, root, _replies))

primitive \nodoc\ _PublicationTrace
  fun sender(replies: Bool): Array[String] val =>
    let start = "resume 0 s1\nsubmit 1\nsubmit 2\n"
    let first: String =
      if replies then start + "closed\n"
      else start + "ack 2\nsubmit 3\nsubmit 4\nclosed\n"
      end
    [ first
      "resume 2 s1\nsubmit 3\nsubmit 4\nclosed\n"
      "resume 4 s1\nsubmit 5\nsubmit 6\nack 6\nsubmit 7\nend 7\nack 7\nclosed\n"
      "resume 7 s1\nend 7\nclosed\n" ]

  fun snapshots(replies: Bool): Array[String] val =>
    let seed = "interval 1 1 2 2\nrecord 1 1 1=a=1\nrecord 2 2 1=b=1\n"
    let prefix: String = "head 2\n" + seed + "end\n"
    let through_four: String = seed +
      "interval 2 2 4 3\nrecord 1 3 1=b=2\nrecord 2 3 2=a=2\n" +
      "record 3 3 3=a=3\n"
    let second: String =
      if replies then "head 4\n" + through_four + "end\n"
      else prefix
      end
    let full: String = "head 7\n" + through_four +
      "interval 3 3 6 0\ninterval 3 4 7 2\n" +
      "record 1 7 1=b=3\nrecord 2 7 2=a=4\nend\n"
    [prefix; second; full; full]

actor \nodoc\ _PublicationRun is (_RecProcOwner & _PairDeadline)
  let _h: pt.TestHelper
  let _root: files.FilePath
  let _timers: time.Timers = time.Timers
  let _replies: Bool
  let _senders: Array[String] val
  let _snapshots: Array[String] val
  // Roles within each round are receiver, worker, sender and inspector.
  let _children: Array[(proc.ProcessMonitor | None)] =
    Array[(proc.ProcessMonitor | None)].init(None, 4)
  var _round: USize = 0
  var _roles: USize = 0
  var _server: String = ""
  var _worker: String = ""
  var _problem: (String | None) = None
  var _uncertain: Bool = false
  var _done: Bool = false

  new create(h: pt.TestHelper, root: files.FilePath, replies: Bool) =>
    _replies = replies
    _senders = _PublicationTrace.sender(replies)
    _snapshots = _PublicationTrace.snapshots(replies)
    _h = h
    _root = root
    _timers(time.Timer(_PairAlarm(this), time.Nanos.from_seconds(50)))
    _start()

  fun ref _start() =>
    _round = _round + 1
    _roles = 0
    _server = ""
    _worker = ""
    _helper(0, "serve:" + _round.string())

  fun ref _helper(role: USize, mode: String) =>
    let action =
      if _replies then "committed-replies:" else "committed-crash:" end
    _spawn(role, ["--fitzroy-storage-helper"; action + mode; _root.path])

  fun ref _spawn(role: USize, args: Array[String] val) =>
    if role != _roles then
      _fail("unexpected launch")
      return
    end
    let id = (_round * 4) + role
    match \exhaustive\ _RecSpawn(_h.env, "tests", args, this, id, role < 2)
    | let p: proc.ProcessMonitor =>
      _roles = _roles + 1
      try _children(role)? = p
      else
        p.dispose()
        _uncertain = true
        _fail("invalid child index")
        return
      end
      p.done_writing()
    | let e: proc.ProcessError => _fail(e.string())
    end

  be proc_listening(run_id: USize, port: U16) =>
    if _done or (_problem isnt None) then return end
    let line: String = "listening 127.0.0.1 " + port.string() + "\n"
    if (port == 0) or ((run_id / 4) != _round) then
      _fail("invalid listener")
    elseif (run_id % 4) == 0 then
      _server = line
      _helper(1, "run:" + _round.string() + ":" + port.string())
    elseif (run_id % 4) == 1 then
      _worker = line
      _spawn(2, ["--fitzroy-publication-sender"; port.string()])
    else _fail("unexpected listener")
    end

  be proc_done(
    run_id: USize,
    status: _Status,
    out: String,
    err: String,
    overflow: Bool)
  =>
    let role = run_id % 4
    try
      if ((run_id / 4) != _round) or (_children(role)? is None) then error end
      _children(role)? = None
    else
      _fail("unexpected exit")
      return
    end
    match status
    | let e: proc.ProcessError if e.error_type is proc.WaitpidError =>
      _uncertain = true
    end
    if _problem is None then
      try
        if overflow then error end
        _check(role, status, out, err)?
      else
        _fail(
          "role " + role.string() + " / " + status.string() + "\n" + out + err)
        return
      end
    end
    _advance()

  fun _check(role: USize, status: _Status, out: String, err: String) ? =>
    if _replies and (_round == 1) then
      if role == 0 then
        if ((status as proc.Signaled).signal() != 9) or (_server == "") or
          (out != _server) or (err != "")
        then
          error
        end
        return
      elseif role == 1 then
        if ((status as proc.Exited).exit_code() != 1) or (_worker == "") or
          (out != (_worker + "ready\n")) or
          (err != "Job / Input / output / connection lost\n")
        then
          error
        end
        return
      end
    end
    let crash = _round <= 2
    if (role == 1) and crash then
      if ((status as proc.Signaled).signal() != 9) or (_worker == "") or
        (err != "")
      then
        error
      end
      // The worker can die before its stdout actor writes ready.
      if (out != _worker) and (out != (_worker + "ready\n")) then error end
      return
    end
    let code = (status as proc.Exited).exit_code()
    if (role == 0) and crash then
      if (code != 1) or (_server == "") or (out != _server) or
        (err != "receiver / connection lost\n")
      then
        error
      end
      return
    end
    if (code != 0) or (err != "") then error end
    let expected: String =
      match role
      | 0 => _server + "confirmed\n"
      | 1 => _worker + "ready\nrecords 7\n"
      | 2 => _senders(_round - 1)?
      | 3 => _snapshots(_round - 1)?
      else error
      end
    if out != expected then error end

  fun ref _advance() =>
    if _done then return end
    for child in _children.values() do
      if child isnt None then return end
    end
    if _problem isnt None then
      _finish()
    elseif _roles == 3 then
      _helper(3, "read:" + _round.string())
    elseif _roles != 4 then
      _fail("missing child")
    elseif _round < 4 then
      _start()
    else
      _finish()
    end

  fun ref _fail(reason: String) =>
    if _done or (_problem isnt None) then return end
    _problem = reason
    for child in _children.values() do
      match child
      | let p: proc.ProcessMonitor => p.dispose()
      end
    end
    _advance()

  fun ref _finish() =>
    _done = true
    _timers.dispose()
    if _uncertain then _h.fail("cleanup uncertain for " + _root.path)
    elseif not _root.remove() then _h.fail("cannot remove " + _root.path)
    end
    match _problem
    | let reason: String => _h.fail("round " + _round.string() + " / " + reason)
    end
    _h.complete((_problem is None) and (not _uncertain))

  be dispose() => _fail("timeout")
  be alarm_failed() => _fail("timer failure")
