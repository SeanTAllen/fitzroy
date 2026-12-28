use net = "net"
use pt = "pony_test"
use time = "time"

class \nodoc\ iso _TestSenderBind is pt.UnitTest
  fun name(): String => "replay/paired/occupied"

  fun apply(h: pt.TestHelper) =>
    h.long_test(time.Nanos.from_seconds(10))
    h.dispose_when_done(_SenderOccupied(h))

actor \nodoc\ _SenderOccupied is
  (net.TCPListenerActor & _InputObserver & _SenderAddress)
  let _h: pt.TestHelper
  let _auth: net.TCPListenAuth
  var _socket: net.TCPListener = net.TCPListener.none()
  var _source: (_ReplaySource | None) = None

  new create(h: pt.TestHelper) =>
    _h = h
    _auth = net.TCPListenAuth(h.env.root)
    _socket = net.TCPListener(_auth, "127.0.0.1", "0", this, net.IP4)

  fun ref _listener(): net.TCPListener => _socket
  fun ref _on_accept(fd: U32): net.TCPConnectionActor ? => error

  fun ref _on_listen_failure() =>
    _h.fail("cannot reserve test port")
    _h.complete(false)

  fun ref _on_listening() =>
    let port = _socket.local_address().port()
    let bind = _SenderBind(_auth, "127.0.0.1", port, this)
    let source = _ReplaySource.paired(this, "s", 1, _InputTurn(0), bind)
    _source = source
    _h.dispose_when_done(source)

  be input_listening(source: _ReplaySource, port: U16) => _h.complete(false)
  be input_ready(source: _ReplaySource) => _h.complete(false)

  be input_record(source: _ReplaySource, turn: _InputTurn, body: _Bytes) =>
    _h.complete(false)

  be input_checkpoint(source: _ReplaySource, turn: _InputTurn) =>
    _h.complete(false)

  be input_settled(source: _ReplaySource, result: (_InputTurn | String)) =>
    _h.assert_true(source is _source)
    match result
    | let err: String => _h.assert_eq[String]("setup / listen failed", err)
    else _h.fail("input reported success on an occupied port")
    end
    _h.complete(true)
