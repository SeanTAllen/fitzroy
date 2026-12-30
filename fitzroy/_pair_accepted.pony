use net = "net"
use time = "time"

actor _PairAccepted is
  (net.TCPConnectionActor & net.ServerLifecycleEventReceiver & _OutputObserver)
  embed _port: _AcceptedHost
  embed _worker: _PairListenerOwner

  new create(
    parent: _PairLaunch,
    root: AmbientAuth,
    fd: U32,
    store: _VerifiedPairStore iso)
  =>
    let verified: _VerifiedPairStore = consume store
    _port =
      _AcceptedHost(
        this, parent, net.TCPConnectAuth(root), verified.spec.endpoints.service)
    _worker = _PairListenerOwner(_port, this, verified)
    let auth = net.TCPServerAuth(net.TCPListenAuth(root))
    _port.conn = net.TCPConnection.server(auth, fd, this, this)

  be query(client: _StatusClient, request: _WorkerQuery) =>
    _PairReply(client, request, _worker)

  fun ref _connection(): net.TCPConnection => _port.conn

  fun ref _on_started() =>
    if _port.done then return end
    _port.parent.started(this)
    _worker.start()

  fun ref _on_start_failure(reason: net.StartFailureReason) =>
    _worker.fail("peer / accept failed")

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

  be advance(task: _ListenerTask) => _worker.advance(task)

  be output(client: _OutputClient, turn: _OutputTurn) =>
    _worker.output(client, turn)

  be output_finished(client: _OutputClient, result: _OutputResult) =>
    _worker.settled(client, result)

class _AcceptedHost is _PairListenerHost
  let _child: _PairAccepted
  let parent: _PairLaunch
  let _auth: net.TCPConnectAuth
  let _port: U16
  var conn: net.TCPConnection = net.TCPConnection.none()
  var done: Bool = false

  new create(
    child: _PairAccepted,
    parent': _PairLaunch,
    auth: net.TCPConnectAuth,
    port: U16)
  =>
    _child = child
    parent = parent'
    _auth = auth
    _port = port

  fun ref socket(): _ReceiverSocket => conn
  fun ref schedule(task: _ListenerTask) => _child.advance(task)

  fun ref open(decision: _WorkerDecision): (_OutputTarget | String) =>
    try
      let wire = _ReceiverWire(decision.binding, decision.session)?
      _ClientTarget(_OutputClient(_auth, _port, wire, decision, _child))
    else "output / invalid session"
    end

  fun ref finished(result: _PairResult) =>
    done = true
    parent.finished(_child, result)
