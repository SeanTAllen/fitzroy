use files = "files"
use proc = "process"
use pt = "pony_test"
use time = "time"

class \nodoc\ iso _TestPairedCrash is pt.UnitTest
  let _cut: USize

  new iso create(cut: USize) => _cut = cut

  fun name(): String =>
    if _cut == 1 then "integration/pair-crash"
    else "integration/pair-crash/cut-" + _cut.string()
    end

  fun apply(h: pt.TestHelper) ? =>
    let ledger = _PublicationLedger(_PublicationInput())?
    let scenario = _PairedPublication(_cut, ledger)
    let root = _RecDir.make(files.FileAuth(h.env.root), "fitz-paired-")?
    h.long_test(time.Nanos.from_seconds(60))
    h.dispose_when_done(_PublicationRun(h, root, consume scenario))

class \nodoc\ iso _PairedPublication
  let _cut: USize
  let _ledger: _PublicationLedger
  var _receiver: String = ""
  var _listener: String = ""
  var _connector: String = ""
  var _service: U16 = 0

  new iso create(cut: USize, ledger: _PublicationLedger) =>
    _cut = cut
    _ledger = ledger

  fun sender(): USize => 3
  fun rounds(): USize => 5

  fun read(round: USize): String =>
    "read:" + round.string() + ":" + _service.string()

  fun action(): String => "committed-paired-" + _cut.string() + ":"

  fun ref reset() =>
    _receiver = ""
    _listener = ""
    _connector = ""
    _service = 0

  fun ref listening(round: USize, role: USize, port: U16)
    : (String | None) ?
  =>
    let line: String = "listening 127.0.0.1 " + port.string() + "\n"
    match role
    | 0 =>
      _receiver = line
      _service = port
      "listen:" + round.string() + ":" + port.string()
    | 1 =>
      _listener = line
      "connect:" + round.string() + ":" + _service.string() + ":" +
        port.string()
    | 2 =>
      _connector = line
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
    let line: String =
      match role
      | 0 => _receiver
      | 1 => _listener
      | 2 => _connector
      else ""
      end
    if (role < sender()) and (line == "") then error end
    if (role < sender()) and (round == (role + 1)) then
      if ((status as proc.Signaled).signal() != 9) or (err != "") then
        error
      end
      // SIGKILL can arrive before the connector flushes its readiness line.
      if (out != line) and ((role != 2) or (out != (line + "ready\n"))) then
        error
      end
      return
    end
    let code = (status as proc.Exited).exit_code()
    let ready: String = if role == 2 then "ready\n" else "" end
    if (round <= 3) and (role < sender()) then
      let reason: String =
        if role == 0 then "receiver / connection lost\n"
        elseif round == 1 then "output / connection lost\n"
        else "peer / connection lost\n"
        end
      if (code != 1) or (out != (line + ready)) or (err != reason) then
        error
      end
      return
    end
    if (code != 0) or (err != "") then error end
    let expected: String =
      match role
      | 0 => line + "confirmed\n"
      | 1 | 2 => line + ready + "records 7\n"
      | 3 => _sender(round)
      | 4 => _ledger.snapshot(round)
      else error
      end
    if out != expected then error end

  fun _sender(round: USize): String =>
    match round
    | 1 => "resume 0 s1\nsubmit 1\nsubmit 2\nclosed\n"
    | 2 | 3 => "resume 2 s1\nsubmit 3\nsubmit 4\nclosed\n"
    | 4 =>
      "resume 4 s1\nsubmit 5\nsubmit 6\nack 6\nsubmit 7\nend 7\nack 7\nclosed\n"
    else "resume 7 s1\nend 7\nclosed\n"
    end
