use files = "files"
use net = "net"
use proc = "process"
use pt = "pony_test"
use time = "time"

primitive \nodoc\ _CoordLaunchTests
  fun apply(test: pt.PonyTest) =>
    test(_TestRecoveryRounds)
    test(_TestLoadRounds)
    test(_TestReplayLoad)
    let empty = _Round(0, 2, [], [], "")
    let seed = _Round(0, 1, ["a"], [1], "a, 1\n")
    let again = _Round(1, 1, ["a"], [2], "a, 2\n")
    let first =
      _Round(
        0,
        2,
        ["A a"; ""; "b a"],
        [2; 3],
        "a, 1\na, 2\nb, 1\na, 3\n"
        where pause' = 2)
    let more = _Round(3, 1, ["a b"], [4], "a, 4\nb, 2\n" where pause' = 4)
    let last = _Round(4, 1, [], [], "")
    test(_TestPair("restart", [empty; first; more; last]))
    let words =
      _Round(
        0, 1, ["a a b"], [1], "a, 1\na, 2\nb, 1\n", 1
        where queries' = _PairQueries((0, 0), (0, 2)))
    let restored =
      _Round(
        1, 1, ["c a"], [2], "c, 1\na, 3\n", 2
        where queries' = _PairQueries((0, 2), (0, 3)))
    let one =
      _Round(
        2, 1, ["b"], [3], "b, 2\n", 3
        where queries' = _PairQueries((0, 3), (0, 3) where one' = true))
    test(_TestPair("status-restart", [words; restored; one]))
    let split =
      _Round(
        0, 1, ["x,x"], [1], "x=10x:1=10", 1
        where queries' = _PairQueries((0, 0), (1, 2), true))
    let live =
      _Round(
        1, 3, ["x,x"; "y,y"], [3], "x=20x:2=10y=10y:1=10"
        where queries' = _PairQueries((1, 2), (2, 5), true))
    test(_TestPair("status-split", [split; live]))
    test(_TestWaitingConnector)
    for fault in
      [ "status-listen"; "status-connect"; "status-conflict-listen"
        "status-conflict-connect" ].values()
    do
      let blocked = _Round(0, 1, [], [], "" where fault' = fault)
      test(_TestPair(fault, [blocked; words]))
    end
    let locks = _Round(0, 1, ["a"], [1], "a, 1\n" where fault' = "locks")
    test(_TestPair("locks", [locks; again]))
    let large =
      _Round(0, 2, [_keys(); "!?"; "a"], [2; 3], _counts(1) + "a, 1\n")
    let buffered =
      _Round(
        3,
        4,
        [_keys(); "b"; "c"; "d"; "a"],
        [7; 8],
        _counts(2) + "b, 1\nc, 1\nd, 1\na, 2\n")
    test(_TestPair("buffered", [large; buffered]))
    for fault in
      ["mismatch"; "refused"; "peer-refused"; "bind"; "epoch"].values()
    do
      let setup = _Round(0, 1, [], [], "" where fault' = fault)
      test(_TestPair(fault, [setup; seed]))
    end
    for fault in ["damage-source"; "damage-sink"].values() do
      let damage = _Round(1, 1, [], [], "" where fault' = fault)
      test(_TestPair(fault, [seed; damage]))
    end
    for fault in ["source-pending"; "sink-pending"; "sink-current"].values() do
      let blocked = _Round(0, 1, ["a"], [], "a, 1\n" where fault' = fault)
      // Only a failed promotion on the sink follows the commit point.
      let retry = if fault == "sink-current" then again else seed end
      test(_TestPair(fault, [blocked; retry]))
      test(_TestSeededRecovery(fault))
    end
    let lost = _Round(1, 1, [], [], "" where fault' = "unavailable")
    test(_TestPair("unavailable", [seed; lost; again]))
    let failed =
      _Round(
        0,
        1,
        ["a"; "x".repeat_str(257)],
        [1],
        "a, 1\n"
        where pause' = 1, fault' = "iterator")
    test(_TestPair("iterator", [failed; again]))

  fun _keys(): String =>
    let keys = recover iso String end
    var i: USize = 0
    while i < 65 do
      keys.append("key" + i.string() + " ")
      i = i + 1
    end
    consume keys

  fun _counts(count: USize): String =>
    let output = recover iso String end
    var i: USize = 0
    while i < 65 do
      output.append("key" + i.string() + ", " + count.string() + "\n")
      i = i + 1
    end
    consume output

class \nodoc\ val _PairQueries
  let before: (USize, USize)
  let after: (USize, USize)
  let split: Bool
  let one: Bool

  new val create(
    before': (USize, USize),
    after': (USize, USize),
    split': Bool = false,
    one': Bool = false)
  =>
    before = before'
    after = after'
    split = split'
    one = one'

class \nodoc\ val _Round
  let base: U64
  let every: U64
  let frames: Array[String] val
  let acks: Array[U64] val
  let output: String
  let _detector: (_CheckOutput | None)
  let pause: U64
  let fault: String
  let trial: (_CrashStep | None)
  let queries: (_PairQueries | None)

  new val create(
    base': U64,
    every': U64,
    frames': Array[String] val,
    acks': Array[U64] val,
    output': String,
    pause': U64 = 0,
    fault': String = "",
    trial': (_CrashStep | None) = None,
    queries': (_PairQueries | None) = None)
  =>
    base = base'
    every = every'
    frames = frames'
    acks = acks'
    output = output'
    pause = pause'
    fault = fault'
    trial = trial'
    queries = queries'
    _detector = None

  new val detector(
    base': U64,
    every': U64,
    frames': Array[String] val,
    acks': Array[U64] val,
    check: _CheckOutput)
  =>
    base = base'
    every = every'
    frames = frames'
    acks = acks'
    output = ""
    pause = 0
    fault = ""
    trial = None
    queries = None
    _detector = check

  fun program(): String =>
    match queries
    | let q: _PairQueries if q.split => return "tests"
    end
    if _detector is None then "word_count" else "multi_partition_detector" end

  fun limit(): USize =>
    if _detector is None then output.size() else 4096 end

  fun clean(): Bool =>
    match trial
    | let step: _CrashStep => step.clean()
    else (fault == "") or (fault == "locks")
    end

  fun send_end(): Bool =>
    match trial
    | let step: _CrashStep => step.ending or step.clean()
    else clean()
    end

  fun accepts_output(bytes: String box): Bool =>
    match _detector
    | let check: _CheckOutput => return check(bytes.clone())
    end
    if (trial isnt None) and (not clean()) then output.at(bytes)
    else output == bytes
    end

  fun opens_sink(): Bool =>
    match trial
    | let step: _CrashStep => step.opens_sink()
    else (not startup()) or (fault == "epoch")
    end

  fun startup(): Bool =>
    match trial
    | let step: _CrashStep => return step.startup()
    end
    match fault
    | "bind" | "mismatch" | "refused" | "damage-source" | "damage-sink"
    | "peer-refused" | "epoch" => true
    | let reason: String if reason.at("status-") => true
    else false
    end

  fun error_for(listener: Bool): String =>
    let lost = "peer / connection lost"
    match fault
    | "epoch" =>
      if listener then "checkpoint / storage / invalid epoch.pending file"
      else lost
      end
    | "status-listen" | "status-connect" => "status / listen failed"
    | "bind" => "peer / listen failed"
    | "peer-refused" => "peer / connection failed"
    | "mismatch" => "peer / job mismatch"
    | "refused" =>
      if listener then "setup / sink connection failed" else lost end
    | "damage-source" | "damage-sink" =>
      "checkpoint / read / invalid checkpoint image"
    | "source-pending" | "sink-pending" =>
      if listener == (fault == "sink-pending") then
        "checkpoint / storage / invalid pending file"
      else lost
      end
    | "sink-current" =>
      if listener then "checkpoint / storage / rename failed" else lost end
    | "iterator" =>
      if listener then "stage 1 / Split (256 bytes per word) / iterator failed"
      else lost
      end
    | "unavailable" =>
      if listener then lost else "input / sender cannot resume from 1" end
    else ""
    end

class \nodoc\ iso _TestPair is pt.UnitTest
  let _case: String
  let _rounds: Array[_Round] val
  let _seconds: U64

  new iso create(
    case': String,
    rounds: Array[_Round] val,
    seconds: U64 = 45)
  =>
    _seconds = seconds
    _case = case'
    _rounds = rounds

  fun name(): String => "integration/coord/" + _case

  fun apply(h: pt.TestHelper) ? =>
    let auth = files.FileAuth(h.env.root)
    let source = _RecDir.make(auth, "fitz-coord-source-")?
    let sink =
      try _RecDir.make(auth, "fitz-coord-sink-")?
      else
        source.remove()
        error
      end
    h.long_test(time.Nanos.from_seconds(_seconds))
    h.dispose_when_done(_PairRunner(h, source, sink, _rounds, _rounds(0)?))

actor \nodoc\ _PairRunner is (_RecSinkOwner & _RecClientOwner & _RecProcOwner)
  let _h: pt.TestHelper
  let _source: files.FilePath
  let _sink: files.FilePath
  let _rounds: Array[_Round] val
  var _index: USize = 0
  var _round: _Round
  var _receiver: _MultiReceiver
  var _retries: USize = 0
  var _port: U16 = 0
  var _peer_port: U16 = 0
  var _input: U16 = 0
  var _listener_status: String = ""
  var _connector_status: String = ""
  var _checks: (_StatusChecks | None) = None
  var _checked: Bool = false
  var _listener: (proc.ProcessMonitor | None) = None
  var _connector: (proc.ProcessMonitor | None) = None
  var _contender: (proc.ProcessMonitor | None) = None
  var _client: (_TestReplayClient | None) = None
  var _resumed: Bool = false
  var _client_done: Bool = false
  var _sink_done: Bool = false
  var _acks: USize = 0
  var _sent: USize = 0
  embed _output: String ref = String
  embed _history: _CrashHistory = _CrashHistory
  var _obstruction: (files.FilePath | None) = None
  var _saved_epoch: String = ""
  var _stopping: Bool = false
  var _finished: Bool = false

  new create(
    h: pt.TestHelper,
    source: files.FilePath,
    sink: files.FilePath,
    rounds: Array[_Round] val,
    first: _Round)
  =>
    _h = h
    _source = source
    _sink = sink
    _rounds = rounds
    _round = first
    _receiver = _MultiReceiver(this, net.TCPListenAuth(h.env.root))

  be sink_listened(port: U16) =>
    if _stopping then return end
    _port = port
    match _round.trial
    | let step: _CrashStep =>
      try _history.prepare(step, _source, _sink)?
      else
        _fail("cannot prepare worker directories")
        return
      end
      _launch(step.first())
      return
    end
    if (_round.fault == "refused") or (_round.fault == "peer-refused") or
      _round.fault.at("status-conflict-")
    then
      _receiver.close_unused()
      return
    end
    if _round.fault == "status-connect" then
      _peer_port = port
      _launch(2)
      return
    end
    if _round.fault.at("damage-") then
      try
        _saved_epoch = _epoch()?
        if not _CorruptDigest(_damaged_dir()) then error end
      else
        _fail("cannot damage checkpoint")
        return
      end
    end
    _launch(1)

  fun _damaged_dir(): files.FilePath =>
    if _round.fault == "damage-source" then _source else _sink end

  fun _epoch(): String ? =>
    let dir = _damaged_dir()
    let bytes = _FixtureFile.read(dir, "epoch")?
    if bytes == "" then error end
    bytes

  fun ref _launch(id: USize) =>
    let listener = (id == 1) or (id == 3)
    let role = if listener then "listen" else "connect" end
    let dir = if listener then _sink else _source end
    let port =
      if (_round.fault == "bind") or _round.fault.at("status-conflict-") then
        _port
      elseif listener then U16(0)
      else _peer_port
      end
    let interval =
      if (not listener) and (_round.fault == "mismatch") then "2"
      else _round.every.string()
      end
    let args: Array[String] val =
      match _round.trial
      | let step: _CrashStep =>
        step.args(dir, role, port, _port, interval)
      else
        match _round.queries
        | let q: _PairQueries if q.split =>
          [ "--fitzroy-coord-helper"; "run"; dir.path; role; port.string()
            _port.string(); interval; "3"; "status"; "1" ]
        | let q: _PairQueries if listener or (not q.one) =>
          [ _port.string(); "checkpoint"; dir.path; interval; "ledger"; role
            port.string(); "status"; "0" ]
        | None if _round.fault.at("status-conflict-") =>
          [ "1"; "checkpoint"; dir.path; interval; "ledger"; role
            port.string(); "status"; port.string() ]
        | None if _round.fault.at("status-") =>
          [ _port.string(); "checkpoint"; dir.path; interval; "ledger"; role
            port.string(); "status"; _port.string() ]
        else
          [ _port.string(); "checkpoint"; dir.path; interval; "ledger"; role
            port.string() ]
        end
      end
    let program =
      if (_round.trial isnt None) or
        ((_round.fault == "locks") and (id <= 2))
      then
        "tests"
      else _round.program()
      end
    match \exhaustive\
      _RecSpawn(_h.env, program, args, this, id where peer = listener)
    | let p: proc.ProcessMonitor =>
      match id
      | 1 => _listener = p
      | 2 => _connector = p
      else _contender = p
      end
    | let err: proc.ProcessError => _fail("spawn failed " + err.string())
    end

  be proc_status(id: USize, status: String, port: U16) =>
    if _stopping then return end
    match _round.queries
    | let q: _PairQueries if (id == 1) and (port > 0) =>
      _peer_port = port
      _listener_status = status
      _check(_StatusChecks.peer_waiting(status, q.split))
    | let q: _PairQueries if (id == 2) and (port > 0) and (not q.one) =>
      _connector_status = status
      _before_input(port, q)
    else _fail("unexpected status listener")
    end

  fun ref _before_input(port: U16, q: _PairQueries) =>
    _input = port
    _check(
      _StatusChecks.coordinated(
        _connector_status, _listener_status, q.split, false, q.before))

  fun ref _check(checks: _StatusChecks) =>
    _checks = checks
    if not checks.start_next(this, _h.env.root) then _fail("no queries") end

  be failed(reason: String) => _fail(reason)

  be status_received() =>
    if _stopping then return end
    match _checks
    | let checks: _StatusChecks =>
      if checks.start_next(this, _h.env.root) then return end
    else
      _fail("unexpected status reply")
      return
    end
    _checks = None
    if _input == 0 then _launch(2)
    elseif _client is None then _connect()
    else
      _checked = true
      try _send()? else _fail("cannot finish replay") end
    end

  be proc_listening(id: USize, port: U16) =>
    if _stopping then return end
    match _round.queries
    | let q: _PairQueries =>
      if (id == 2) and (port > 0) and q.one then _before_input(port, q)
      else _fail("missing status listener")
      end
      return
    end
    match _round.trial
    | let step: _CrashStep if step.solo != 0 =>
      _fail("rejected worker opened a port")
      return
    end
    if (id > 2) or (port == 0) then
      _fail("unexpected listener")
    elseif id == 1 then
      _peer_port = port
      if _round.fault == "epoch" then
        try _block(_sink, "epoch.pending")?
        else
          _fail("cannot block listener epoch publication")
          return
        end
      end
      _launch(2)
    elseif _round.startup() then
      _fail("source opened before recovery")
    else
      _input = port
      if _round.fault == "locks" then _launch(3) else _connect() end
    end

  fun ref _connect() =>
    let auth = net.TCPConnectAuth(_h.env.root)
    _client = _TestReplayClient(this, auth, _input, 2)

  be client_resume(id: USize, pos: U64, stream_id: String) =>
    if _stopping then return end
    if _resumed or (pos != _round.base) or (stream_id != "ledger") then
      _fail("unexpected RESUME " + pos.string() + " " + stream_id)
      return
    end
    _resumed = true
    try
      match _round.fault
      | "source-pending" => _block(_source, "pending")?
      | "sink-pending" => _block(_sink, "pending")?
      | "sink-current" => _block(_sink, "current")?
      | "unavailable" =>
        (_client as _TestReplayClient).send_msg(_RecMsg.unavailable(5))
        return
      end
      _send()?
    else _fail("cannot start replay")
    end

  fun ref _block(dir: files.FilePath, name: String) ? =>
    let path = files.FilePath.from(dir, name, dir.caps)?
    if path.exists() or (not path.mkdir()) then error end
    _obstruction = path

  fun ref _send() ? =>
    let client = _client as _TestReplayClient
    while _sent < _round.frames.size() do
      let body = _round.frames(_sent)?
      _sent = _sent + 1
      let frame = _round.base + _sent.u64()
      client.send_msg(_RecMsg.data(frame, body)?)
      if frame == _round.pause then return end
    end
    if (_round.queries isnt None) and (not _checked) then return end
    if _round.send_end() then
      client.send_msg(_RecMsg.finish(_round.base + _sent.u64()))
    end

  be client_checkpointed(id: USize, pos: U64) =>
    if _stopping then return end
    try
      if (not _resumed) or (_round.acks(_acks)? != pos) then error end
      _acks = _acks + 1
      if pos == _round.pause then
        match _round.queries
        | let q: _PairQueries => _live(q)
        else _send()?
        end
      end
    else _fail("unexpected CHECKPOINTED " + pos.string())
    end

  be client_closed(id: USize) =>
    if _stopping then return end
    if (not _resumed) or (_acks != _round.acks.size()) then
      _fail("replay closed before all expected replies")
      return
    end
    _client_done = true
    _advance()

  be client_failed(id: USize, reason: String) => _fail(reason)
  be sink_failed(reason: String) => _fail(reason)

  be sink_received(id: USize, text: String) =>
    if _stopping then return end
    if (id != 1) or ((_output.size() + text.size()) > _round.limit()) then
      _fail("unexpected sink data " + text.trim(0, 256))
      return
    end
    _output.append(text)
    // END would checkpoint the new keys before we could query live counts.
    match _round.queries
    | let q: _PairQueries if (_round.pause == 0) and
        (_output.size() == _round.limit()) =>
      _live(q)
    end

  fun ref _live(q: _PairQueries) =>
    _check(
      _StatusChecks.coordinated(
        _connector_status, _listener_status, q.split, true, q.after))

  be sink_closed(id: USize) =>
    if _stopping then return end
    if (id != 1) or (not _round.accepts_output(_output)) or
      (not _round.opens_sink())
    then
      let size = _output.size()
      let start = if size > 256 then size - 256 else 0 end
      _fail(
        "unexpected output (" + size.string() + " bytes) " +
          _output.substring(start.isize()))
      return
    end
    _sink_done = true
    _advance()

  be sink_unused_ok() =>
    if _stopping then return end
    _sink_done = true
    match _round.fault
    | "refused" | "status-conflict-listen" => _launch(1)
    | "status-conflict-connect" => _launch(2)
    | "peer-refused" =>
      _peer_port = _port
      _launch(2)
    else _advance()
    end

  be proc_done(
    id: USize,
    status: _Status,
    out: String,
    err: String,
    overflow: Bool)
  =>
    match id
    | 1 => _listener = None
    | 2 => _connector = None
    else _contender = None
    end
    if _stopping then
      _finish(false)
      return
    end
    if (not overflow) and _round.fault.at("status-conflict-") and
      _StatusConflict.retry(status, out, err, _retries)
    then
      _retries = _retries + 1
      _sink_done = false
      _receiver = _MultiReceiver(this, net.TCPListenAuth(_h.env.root))
      return
    end
    if overflow or (not _expected(id, status, out, err)) then
      _fail(
        "child " + id.string() + " " + status.string() + " stdout " + out +
          " stderr " + err)
      return
    end
    match id
    | 3 => _launch(4)
    | 4 => _connect()
    else _advance()
    end

  fun _expected(id: USize, status: _Status, out: String, err: String): Bool =>
    let status_port =
      if id == 1 then _listener_status else _connector_status end
    let prefix =
      if status_port == "" then _prefix(id)
      else "status 127.0.0.1 " + status_port + "\n" + _prefix(id)
      end
    match _round.trial
    | let step: _CrashStep if not step.clean() =>
      return step.expected(id, status, out, err, prefix)
    end
    let code =
      match status
      | let exit: proc.Exited => exit.exit_code()
      else return false
      end
    if id > 2 then
      return (code == 1) and (out == "") and
        err.contains("checkpoint / storage / store locked")
    end
    if _round.fault.at("status-conflict-") then
      return (code == 1) and (out == "") and
        (err == "Word Count / Input / status / port conflict\n")
    end
    if _round.clean() then
      let count = _round.base + _round.frames.size().u64()
      (code == 0) and (err == "") and
        (out == (prefix + "records " + count.string() + "\n"))
    else
      (code == 1) and (out == prefix) and
        err.contains(_round.error_for(id == 1))
    end

  fun _prefix(id: USize): String =>
    if (id == 1) and (_peer_port != 0) then
      "peer 127.0.0.1 " + _peer_port.string() + "\n"
    elseif (id == 2) and (_input != 0) then
      "listening 127.0.0.1 " + _input.string() + "\nready\n"
    else ""
    end

  fun ref _advance() =>
    if (_listener isnt None) or (_connector isnt None) or
      (_contender isnt None)
    then
      return
    end
    if _round.startup() then
      if (not _sink_done) and _round.opens_sink() then return end
      if not _sink_done then
        _receiver.verify_unused(_h.env.root)
        return
      end
    elseif (not _client_done) or (not _sink_done) then
      return
    end
    _receiver.shutdown()
    try
      match _round.trial
      | let step: _CrashStep =>
        match _history.check_pair(step, _source, _sink, _sent == 0)?
        | let problem: String =>
          _fail(problem)
          return
        end
      end
      match _obstruction = None
      | let path: files.FilePath => if not path.remove() then error end
      end
      if _round.fault.at("damage-") and (_epoch()? != _saved_epoch) then
        _fail("rejecting worker advanced its epoch")
        return
      end
      if (_round.fault == "mismatch") or (_round.fault == "peer-refused") or
        _round.fault.at("status-")
      then
        for dir in [_source; _sink].values() do
          if files.FilePath.from(dir, "epoch", dir.caps)?.exists() then
            _fail("failed handshake published an epoch")
            return
          end
        end
      end
      _index = _index + 1
      if _index == _rounds.size() then
        _stopping = true
        _finish(true)
        return
      end
      _round = _rounds(_index)?
      _retries = 0
      _peer_port = 0
      _input = 0
      _listener_status = ""
      _connector_status = ""
      _checked = false
      _client = None
      _resumed = false
      _client_done = false
      _sink_done = false
      _acks = 0
      _sent = 0
      _output.clear()
      _receiver = _MultiReceiver(this, net.TCPListenAuth(_h.env.root))
    else _fail("failure checking directories between rounds")
    end

  fun ref _fail(reason: String) =>
    if _stopping then return end
    _h.fail("round " + (_index + 1).string() + " " + reason)
    _stop()

  fun ref _stop() =>
    if _stopping then return end
    _stopping = true
    _receiver.shutdown()
    match _client
    | let client: _TestReplayClient => client.close_client()
    end
    for child in [_listener; _connector; _contender].values() do
      match child
      | let p: proc.ProcessMonitor => p.dispose()
      end
    end
    _finish(false)

  fun ref _finish(success: Bool) =>
    if _finished or (_listener isnt None) or (_connector isnt None) or
      (_contender isnt None)
    then
      return
    end
    _finished = true
    let a = _source.remove()
    let b = _sink.remove()
    if not (a and b) then _h.fail("temporary directory cleanup failed") end
    _h.complete(success and a and b)

  be dispose() => _stop()
