use net = "net"
use time = "time"

// One connection per fenced attempt.
// On cancellation the observer must ignore progress already in its mailbox
// and await output_finished. A clean local close cannot prove that the
// receiver processed CONFIRM.
actor _OutputClient is
  (net.TCPConnectionActor & net.ClientLifecycleEventReceiver)
  embed _port: _OutputRelay
  embed _transport: _OutputTransport

  new create(
    auth: net.TCPConnectAuth,
    port: U16,
    wire: _ReceiverWire,
    decision: _WorkerDecision,
    observer: _OutputObserver)
  =>
    _port = _OutputRelay(this, observer)
    _transport = _OutputTransport(_port, this, wire, decision)
    match net.MakeConnectionTimeout(_OutputDeadline.connect_ms())
    | let timeout: net.ConnectionTimeout =>
      _port.conn =
        net.TCPConnection.client(
          auth, "127.0.0.1", port.string(), "", this, this
          where ip_version = net.IP4, connection_timeout = timeout)
    else _Unreachable()
    end

  fun ref _connection(): net.TCPConnection => _port.conn

  fun ref _on_connected() => _transport.connected()

  fun ref _on_connection_failure(reason: net.ConnectionFailureReason) =>
    _transport.connection_failed(reason)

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

  be record(turn: _OutputTurn, frame: U64, chunks: Array[ByteSeq] val) =>
    _transport.record(turn, frame, chunks)

  be prepare(turn: _OutputTurn, cp: U64, position: U64) =>
    _transport.prepare(turn, cp, position)

  be commit(turn: _OutputTurn, decision: _LiveCommit) =>
    _transport.commit(turn, decision)

  be finish(turn: _OutputTurn, position: U64) =>
    _transport.finish(turn, position)

  be dispose() => _transport.dispose()

class _OutputRelay is _OutputPort
  let _client: _OutputClient
  let _observer: _OutputObserver
  var conn: net.TCPConnection = net.TCPConnection.none()

  new create(client: _OutputClient, observer: _OutputObserver) =>
    _client = client
    _observer = observer

  fun ref socket(): _ReceiverSocket => conn
  fun ref progress(turn: _OutputTurn) => _observer.output(_client, turn)

  fun ref finished(result: _OutputResult) =>
    _observer.output_finished(_client, result)
