use net = "net"
use time = "time"

actor _ReceiverConnection is
  (net.TCPConnectionActor & net.ServerLifecycleEventReceiver)
  embed _port: _ReceiverRelay
  embed _transport: _ReceiverTransport

  new create(
    parent: _ServeReceiver,
    auth: net.TCPServerAuth,
    fd: U32,
    owner: _VerifiedLedger iso,
    quota: U64)
  =>
    _port = _ReceiverRelay(parent)
    _transport = _ReceiverTransport(_port, this, consume owner, quota)
    _port.conn = net.TCPConnection.server(auth, fd, this, this)

  fun ref _connection(): net.TCPConnection => _port.conn

  fun ref _on_started() =>
    _transport.started()
    _port.parent.started()

  fun ref _on_start_failure(reason: net.StartFailureReason) =>
    _transport.fail("receiver / accept failed")

  fun ref _on_received(data: Array[U8] iso): net.ReadAction =>
    _transport.receive(consume data)

  fun ref _on_send_accepted(
    token: net.SendToken,
    data: (ByteSeq | ByteSeqIter))
  =>
    _transport.accepted(token.id)

  fun ref _on_sent(token: net.SendToken) => _transport.sent_id(token.id)
  fun ref _on_unthrottled() => _transport.writable()
  fun ref _on_closed() => _transport.closed()

  be expired(timer: time.Timer tag, fired: Bool) =>
    _transport.expired(timer, fired)

  // A hard close before startup has no close callback to release the ledger.
  be dispose() => _transport.dispose()

class _ReceiverRelay is _ReceiverPort
  let parent: _ServeReceiver
  var conn: net.TCPConnection = net.TCPConnection.none()

  new create(parent': _ServeReceiver) => parent = parent'

  fun ref socket(): _ReceiverSocket => conn
  fun ref finished(result: _ReceiverResult) => parent.finished(result)
