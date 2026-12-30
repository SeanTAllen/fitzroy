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
    h.dispose_when_done(_PublicationRun(h, root, _SinglePublication(_replies)))

class \nodoc\ iso _TestWindowPublication is pt.UnitTest
  let _crash: Bool

  new iso create(crash: Bool) => _crash = crash

  fun name(): String =>
    if _crash then "integration/committed-crash/window-recovery"
    else "integration/committed-crash/window-live"
    end

  fun apply(h: pt.TestHelper) ? =>
    let root = _RecDir.make(files.FileAuth(h.env.root), "fitz-window-")?
    h.long_test(time.Nanos.from_seconds(60))
    h.dispose_when_done(
      _PublicationRun(h, root, _SinglePublication.windows(_crash)))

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

class \nodoc\ _SinglePublication
  let _replies: Bool
  let _action: String
  let _kills: USize
  let _senders: Array[String] val
  let _snapshots: Array[String] val
  var _server: String = ""
  var _worker: String = ""

  new iso create(replies: Bool) =>
    _replies = replies
    _action = if replies then "committed-replies:" else "committed-crash:" end
    _kills = 2
    _senders = _PublicationTrace.sender(replies)
    _snapshots = _PublicationTrace.snapshots(replies)

  new iso windows(crash: Bool) =>
    _replies = false
    _action =
      if crash then "committed-window-crash:" else "committed-window-live:" end
    _kills = if crash then 3 else 1 end
    let start =
      "resume 0 s1\nsubmit 1\nsubmit 2\nack 2\nsubmit 3\nsubmit 4\nclosed\n"
    let tail =
      "resume 4 s1\nsubmit 5\nsubmit 6\nack 6\nsubmit 7\nend 7\nack 7\nclosed\n"
    let repeat_end = "resume 7 s1\nend 7\nclosed\n"
    _senders =
      if crash then [start; tail; repeat_end; repeat_end; repeat_end]
      else [start; tail; repeat_end]
      end
    // The first window totals 7 bytes. END closes the 3-byte partial window.
    let first: String =
      "interval 1 1 2 0\ninterval 1 2 4 1\n" +
        "record 1 4 1=group/1/7\n"
    let prefix: String = "head 4\n" + first + "end\n"
    let data: String =
      "head 7\n" + first +
        "interval 2 3 6 0\ninterval 2 4 7 0\n"
    let waiting: String = data + "end\n"
    let epoch = if crash then "3" else "2" end
    let final: String =
      data + "interval " + epoch + " 5 7 1\n" +
        "record 1 0 1=group/1/3\nend\n"
    _snapshots =
      if crash then [prefix; waiting; waiting; final; final]
      else [prefix; final; final]
      end

  fun sender(): USize => 2
  fun rounds(): USize => _senders.size()

  fun read(round: USize): String => "read:" + round.string()

  fun action(): String => _action

  fun ref reset() =>
    _server = ""
    _worker = ""

  fun ref listening(round: USize, role: USize, port: U16)
    : (String | None) ?
  =>
    let line: String = "listening 127.0.0.1 " + port.string() + "\n"
    match role
    | 0 =>
      _server = line
      "run:" + round.string() + ":" + port.string()
    | 1 =>
      _worker = line
      None
    else error
    end

  fun check(
    round: USize,
    role: USize,
    status: _Status,
    out: String,
    err: String)
    ?
  =>
    if _replies and (round == 1) then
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
    let crash = round <= _kills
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
      | 2 => _senders(round - 1)?
      | 3 => _snapshots(round - 1)?
      else error
      end
    if out != expected then error end

actor \nodoc\ _PublicationRun is (_RecProcOwner & _PairDeadline)
  let _h: pt.TestHelper
  let _root: files.FilePath
  let _timers: time.Timers = time.Timers
  let _scenario: (_SinglePublication | _PairedPublication)
  let _children: Array[(proc.ProcessMonitor | None)]
  let _width: USize
  var _round: USize = 0
  var _roles: USize = 0
  var _problem: (String | None) = None
  var _uncertain: Bool = false
  var _done: Bool = false

  new create(
    h: pt.TestHelper,
    root: files.FilePath,
    scenario: (_SinglePublication iso | _PairedPublication iso))
  =>
    _scenario = consume scenario
    // The sender and inspector follow all the processes with listening ports.
    _width = _scenario.sender() + 2
    _children = Array[(proc.ProcessMonitor | None)].init(None, _width)
    _h = h
    _root = root
    _timers(time.Timer(_PairAlarm(this), time.Nanos.from_seconds(50)))
    _start()

  fun ref _start() =>
    _round = _round + 1
    _roles = 0
    _scenario.reset()
    _helper(0, "serve:" + _round.string())

  fun ref _helper(role: USize, mode: String) =>
    let action = _scenario.action()
    _spawn(role, ["--fitzroy-storage-helper"; action + mode; _root.path])

  fun ref _spawn(role: USize, args: Array[String] val) =>
    if role != _roles then
      _fail("role " + role.string() + " / unexpected launch")
      return
    end
    let id = (_round * _width) + role
    let listen = role < _scenario.sender()
    match \exhaustive\ _RecSpawn(_h.env, "tests", args, this, id, listen)
    | let p: proc.ProcessMonitor =>
      _roles = _roles + 1
      try _children(role)? = p
      else
        p.dispose()
        _uncertain = true
        _fail("role " + role.string() + " / invalid child index")
        return
      end
      p.done_writing()
    | let e: proc.ProcessError =>
      _fail("role " + role.string() + " / " + e.string())
    end

  be proc_listening(run_id: USize, port: U16) =>
    if _done or (_problem isnt None) then return end
    let role = run_id % _width
    try
      if (port == 0) or ((run_id / _width) != _round) or
        ((role + 1) != _roles) or (_children(role)? is None)
      then
        error
      end
      match _scenario.listening(_round, role, port)?
      | let next: String => _helper(_roles, next)
      else _spawn(_roles, ["--fitzroy-publication-sender"; port.string()])
      end
    else _fail("role " + role.string() + " / invalid listener")
    end

  be proc_done(
    run_id: USize,
    status: _Status,
    out: String,
    err: String,
    overflow: Bool)
  =>
    let role = run_id % _width
    try
      if ((run_id / _width) != _round) or (_children(role)? is None) then
        error
      end
      _children(role)? = None
    else
      _fail("role " + role.string() + " / unexpected exit")
      return
    end
    match status
    | let e: proc.ProcessError if e.error_type is proc.WaitpidError =>
      _uncertain = true
    end
    if _problem is None then
      try
        if overflow then error end
        _scenario.check(_round, role, status, out, err)?
      else
        _fail(
          "role " + role.string() + " / " + status.string() + "\n" + out + err)
        return
      end
    end
    _advance()

  fun ref _advance() =>
    if _done then return end
    for child in _children.values() do
      if child isnt None then return end
    end
    if _problem isnt None then
      _finish()
    elseif _roles == (_width - 1) then
      _helper(_roles, _scenario.read(_round))
    elseif _roles != _width then
      _fail("missing child")
    elseif _round < _scenario.rounds() then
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
