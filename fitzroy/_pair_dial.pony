use net = "net"
use time = "time"

actor _PairDial is
  (net.TCPConnectionActor & net.ClientLifecycleEventReceiver & _InputObserver
    & _SenderAddress)
  embed _port: _DialHost
  embed _worker: _PairConnectorOwner

  new create(
    parent: _PairLaunch,
    root: AmbientAuth,
    port: U16,
    store: _VerifiedPairStore iso)
  =>
    let verified: _VerifiedPairStore = consume store
    _port = _DialHost(this, parent, root, verified.spec)
    _worker = _PairConnectorOwner(_port, this, verified)
    match net.MakeConnectionTimeout(30_000)
    | let timeout: net.ConnectionTimeout =>
      _port.conn =
        net.TCPConnection.client(
          net.TCPConnectAuth(root),
          "127.0.0.1",
          port.string(),
          "",
          this,
          this
          where ip_version = net.IP4, connection_timeout = timeout)
    else _Unreachable()
    end

  be query(client: _StatusClient, request: _WorkerQuery) =>
    _PairReply(client, request, _worker)

  fun ref _connection(): net.TCPConnection => _port.conn

  fun ref _on_connected() =>
    if _port.done then return end
    _port.parent.started(this)
    _worker.start()

  fun ref _on_connection_failure(reason: net.ConnectionFailureReason) =>
    _worker.fail("peer / connection failed")

  fun ref _on_received(data: Array[U8] iso): net.ReadAction =>
    _worker.receive(consume data)

  fun ref _on_send_accepted(
    token: net.SendToken,
    data: (ByteSeq | ByteSeqIter))
  =>
    _worker.accepted(token.id)

  fun ref _on_sent(token: net.SendToken) => _worker.sent_id(token.id)
  fun ref _on_unthrottled() => _worker.writable()
  fun ref _on_closed() => _worker.closed()

  be expired(timer: time.Timer tag, fired: Bool) =>
    _worker.expired(timer, fired)

  // Closing before initialization can leave us without a close callback.
  be dispose() => _worker.fail("peer / cancelled")

  be advance(task: _ConnectorTask) => _worker.advance(task)

  be input_listening(source: _ReplaySource, port: U16) =>
    if _worker.input_listening(source) then _port.parent.bound(this, port) end

  be input_ready(source: _ReplaySource) =>
    if _worker.input_ready(source) then _port.parent.ready(this) end

  be input_record(source: _ReplaySource, turn: _InputTurn, body: _Bytes) =>
    _worker.record(source, turn, body)

  be input_checkpoint(source: _ReplaySource, turn: _InputTurn) =>
    _worker.checkpoint(source, turn)

  be input_settled(source: _ReplaySource, result: (_InputTurn | String)) =>
    _worker.settled(source, result)

class _DialHost is _PairConnectorHost
  let _dial: _PairDial
  let parent: _PairLaunch
  let _bind: _SenderBind
  let _spec: _CommittedCoordSpec
  var conn: net.TCPConnection = net.TCPConnection.none()
  var done: Bool = false

  new create(
    dial: _PairDial,
    parent': _PairLaunch,
    root: AmbientAuth,
    spec: _CommittedCoordSpec)
  =>
    _dial = dial
    parent = parent'
    _spec = spec
    let ep = spec.endpoints
    _bind = _SenderBind(net.TCPListenAuth(root), ep.host, ep.port, dial)

  fun ref socket(): _ReceiverSocket => conn
  fun ref schedule(task: _ConnectorTask) => _dial.advance(task)

  fun ref open(turn: _InputTurn): _InputTarget =>
    let source =
      _ReplaySource.paired(
        _dial, _spec.stream_id, _spec.every_frames, turn, _bind)
    _SourceTarget(source, turn)

  fun ref finished(result: _PairResult) =>
    done = true
    parent.finished(_dial, result)
