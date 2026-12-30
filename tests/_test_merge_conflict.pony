use files = "files"
use net = "net"
use pt = "pony_test"
use proc = "process"
use time = "time"

class \nodoc\ iso _TestMergeConflict is pt.UnitTest
  let _role: String

  new iso create(role: String) => _role = role

  fun name(): String => "integration/merge-conflict/" + _role

  fun apply(h: pt.TestHelper) ? =>
    let bin = h.env.args(0)?
    let path =
      if _role == "local" then bin
      else files.Path.join(files.Path.dir(bin), "local_totals")
      end
    h.long_test(time.Nanos.from_seconds(20))
    let binary = files.FilePath(files.FileAuth(h.env.root), path)
    h.dispose_when_done(_MergeConflict(h, binary, _role))

actor \nodoc\ _MergeConflict is (_ReceiverOwner & _RecSinkOwner)
  let _h: pt.TestHelper
  let _binary: files.FilePath
  let _role: String
  let _receiver: _Receiver
  var _reserve: (_MultiReceiver | None) = None
  var _sink: String = ""
  var _port: String = ""
  var _retries: USize = 0
  var _worker: (_Worker | None) = None
  var _stopped: Bool = false

  new create(h: pt.TestHelper, binary: files.FilePath, role: String) =>
    _h = h
    _binary = binary
    _role = role
    _receiver = _Receiver(this, net.TCPListenAuth(h.env.root), false)

  be listened(port: U16) =>
    _sink = port.string()
    _choose_port()

  fun ref _choose_port() =>
    if not _stopped then
      _reserve = _MultiReceiver(this, net.TCPListenAuth(_h.env.root))
    end

  be sink_listened(port: U16) =>
    _port = port.string()
    match _reserve
    | let candidate: _MultiReceiver => candidate.close_unused()
    end

  be sink_unused_ok() =>
    if _stopped then return end
    let args: Array[String] val =
      if _role == "local" then
        ["--fitzroy-merge"; _sink; "conflict"; _port]
      else
        // Reusing the sink port makes an early peer connection fail the test.
        let peer = if _role == "connect" then _sink else "0" end
        [_sink; _role; peer; "0"; _port; "status"; _port]
      end
    let owner: _MergeConflict tag = this
    let report: _Report =
      {(result, out, err, status) =>
        owner.finished(result is _EarlyExit, out, err, status)
      }
    let delay = time.Nanos.from_seconds(5)
    _worker = _Worker(_h.env, _binary, args, delay, delay, report)

  be finished(early: Bool, out: String, err: String, status: _Status) =>
    if _stopped then return end
    _worker = None
    let label =
      match _role
      | "local" => "Counts / A + B"
      | "listen" => "Totals / Left + Right"
      else "Totals / Left + Right / left"
      end
    if early and
      _StatusConflict.retry(status, out, err, _retries, label)
    then
      _retries = _retries + 1
      _choose_port()
      return
    end
    _h.assert_true(early)
    match status
    | let exit: proc.Exited => _h.assert_eq[I32](1, exit.exit_code())
    else _h.fail(status.string())
    end
    _h.assert_eq[String]("", out)
    _h.assert_eq[String](label + " / status / port conflict\n", err)
    _receiver.verify_unused(_h.env.root)

  be receiver_ready() => _fail("unexpected data connection")
  be received(bytes: String) => _fail("unexpected data")
  be failed(reason: String) => _fail(reason)
  be sink_failed(reason: String) => _fail(reason)
  be sink_closed(id: USize) => _fail("reservation accepted a client")
  be sink_received(id: USize, text: String) => _fail("unexpected data")

  be receiver_closed() =>
    if _stopped then return end
    _stopped = true
    _h.complete(true)

  fun ref _fail(reason: String) =>
    if _stopped then return end
    _stopped = true
    _h.fail(reason)
    _h.complete(false)

  be dispose() =>
    _stopped = true
    _receiver.shutdown()
    match _reserve
    | let candidate: _MultiReceiver => candidate.shutdown()
    end
    match _worker
    | let worker: _Worker => worker.dispose()
    end
