use files = "files"
use net = "net"
use pt = "pony_test"
use time = "time"

class \nodoc\ iso _TestPairSetup is pt.UnitTest
  let _mode: String

  new iso create(mode: String) => _mode = mode

  fun name(): String => "pair/tcp/" + _mode

  fun apply(h: pt.TestHelper) ? =>
    let role =
      if _mode == "refused" then _CoordConnectorRole else _CoordListenerRole end
    let spec = _PairContract(_CutExample(), role, 3)?
    let disk = _TestPairDisk(h, spec)?
    h.long_test(time.Nanos.from_seconds(10))
    h.dispose_when_done(_SetupProbe(h, disk.dir, spec, _mode))

actor \nodoc\ _SetupProbe is (net.TCPListenerActor & _PairObserver)
  let _h: pt.TestHelper
  let _dir: files.FilePath
  let _spec: _CommittedCoordSpec
  let _mode: String
  var _socket: net.TCPListener = net.TCPListener.none()
  var _port: U16 = 0
  var _worker: (_PairLaunch | None) = None
  var _stopped: Bool = false
  var _announced: Bool = false

  new create(
    h: pt.TestHelper,
    dir: files.FilePath,
    spec: _CommittedCoordSpec,
    mode: String)
  =>
    _h = h
    _dir = dir
    _spec = spec
    _mode = mode
    if mode == "waiting" then
      _listen()
    else
      _socket =
        net.TCPListener(
          net.TCPListenAuth(h.env.root), "127.0.0.1", "0", this, net.IP4)
    end

  fun ref _listen() =>
    _worker =
      _PairLaunch.listen(
        _h.env.root, _dir, _spec, _TestWorkerFixture.id(), _port, this)

  fun ref _listener(): net.TCPListener => _socket

  fun ref _on_accept(fd: U32): net.TCPConnectionActor ? =>
    if _stopped or (_mode != "refused") then error end
    let peer = _RefusalServer(_h, fd)
    _h.dispose_when_done(peer)
    peer

  fun ref _on_listening() =>
    _port = _socket.local_address().port()
    if _stopped then _socket.close()
    elseif _mode == "refused" then
      _h.dispose_when_done(_RefusalClient(_h, this, _port))
    else _listen()
    end

  fun ref _on_listen_failure() => _h.complete(false)

  be refused_port(port: U16) =>
    if _stopped or (_mode != "refused") then return end
    _worker =
      _PairLaunch.connect(
        _h.env.root, _dir, _spec, _TestWorkerFixture.id(), port, this)

  be peer_listening(port: U16) =>
    _h.assert_eq[String]("waiting", _mode)
    _h.assert_true(port > 0)
    _h.assert_false(_announced)
    _announced = true
    match _worker
    | let w: _PairLaunch =>
      w.dispose()
      w.dispose()
    end

  be sender_listening(port: U16) => _h.complete(false)
  be sender_ready() => _h.complete(false)

  be worker_finished(role: _CoordRole, result: _ReplayResult) =>
    _h.assert_true(role is _spec.role)
    _h.assert_eq[Bool](_mode == "waiting", _announced)
    let reason =
      match _mode
      | "refused" => "peer / connection failed"
      | "waiting" => "peer / cancelled"
      else "peer / listen failed"
      end
    try
      _h.assert_eq[String](reason, result.failure as String)
      let op =
        _PairStorage.open(_dir, _spec, _TestWorkerFixture.id()) as _OpeningPair
      _h.assert_true(op.dispose() is None)
      _h.complete(true)
    else _h.complete(false)
    end

  be dispose() =>
    _stopped = true
    if _mode != "waiting" then _socket.close() end
    match _worker
    | let worker: _PairLaunch => worker.dispose()
    end

// Keep both ends open. The client's local port has no listener and stays
// in use while the worker verifies its store and attempts to connect.
actor \nodoc\ _RefusalClient is
  (net.TCPConnectionActor & net.ClientLifecycleEventReceiver)
  let _h: pt.TestHelper
  let _probe: _SetupProbe
  var _conn: net.TCPConnection = net.TCPConnection.none()

  new create(h: pt.TestHelper, probe: _SetupProbe, port: U16) =>
    _h = h
    _probe = probe
    _conn =
      net.TCPConnection.client(
        net.TCPConnectAuth(h.env.root),
        "127.0.0.1",
        port.string(),
        "",
        this,
        this
        where ip_version = net.IP4)

  fun ref _connection(): net.TCPConnection => _conn

  fun ref _on_connected() =>
    _probe.refused_port(_conn.local_address().port())

  fun ref _on_connection_failure(reason: net.ConnectionFailureReason) =>
    _h.complete(false)

actor \nodoc\ _RefusalServer is
  (net.TCPConnectionActor & net.ServerLifecycleEventReceiver)
  let _h: pt.TestHelper
  var _conn: net.TCPConnection = net.TCPConnection.none()

  new create(h: pt.TestHelper, fd: U32) =>
    _h = h
    let auth = net.TCPServerAuth(net.TCPListenAuth(h.env.root))
    _conn = net.TCPConnection.server(auth, fd, this, this)

  fun ref _connection(): net.TCPConnection => _conn

  fun ref _on_start_failure(reason: net.StartFailureReason) =>
    _h.complete(false)
