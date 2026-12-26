use files = "files"
use net = "net"
use pt = "pony_test"
use time = "time"

actor \nodoc\ _TestAccepted is net.TCPConnectionActor
  embed _socket: net.TCPConnection = net.TCPConnection.none()

  fun ref _connection(): net.TCPConnection => _socket

class \nodoc\ _TestServiceFixture is _ReceiverService
  let h: pt.TestHelper
  let dir: files.FilePath
  var state: _ServicePhase
  embed startup: _Startup = _Startup(_WatchStub)
  embed alarms: Array[time.Timer tag] = Array[time.Timer tag]
  embed results: Array[_ReceiverResult] = Array[_ReceiverResult]
  embed io: _ResolutionProbe
  embed port: _TestReceiverPort
  let child: _TestAccepted = _TestAccepted
  var transport: (_ReceiverTransport | None) = None
  var queued: USize = 1
  var binds: USize = 0
  var closes: USize = 0
  var launches: USize = 0
  var cancels: USize = 0
  var announced: USize = 0
  var busy: Bool = false

  new create(
    h': pt.TestHelper,
    dir': files.FilePath,
    id: _Bytes = _ReceiverFixture.id(),
    fault: String = "")
  =>
    h = h'
    dir = dir'
    io = _ResolutionProbe(dir')
    port = _TestReceiverPort(h', dir', io)
    port.notify_abort = false
    let op =
      recover iso
        _OpenLedger(dir', id, _ResolutionProbe(dir', fault))
      end
    state = _ServiceOpen(consume op)

  fun ref phase(): _ServicePhase => state
  fun ref enter(next: _ServicePhase) => state = next
  fun ref setup(): _Startup => startup
  fun ref arm() => alarms.push(startup.start())
  fun ref schedule() => queued = queued + 1

  fun ref bind() =>
    h.assert_true(_WriterFixture.held(dir))
    binds = binds + 1

  fun ref close_listener() =>
    closes = closes + 1
    state.closed(this)

  fun ref ready(number: U16) =>
    h.assert_true(_WriterFixture.held(dir))
    h.assert_eq[U16](9012, number)
    announced = announced + 1

  fun ref launch(fd: U32, owner: _VerifiedLedger iso): net.TCPConnectionActor =>
    h.assert_true(_WriterFixture.held(dir))
    h.assert_eq[U32](23, fd)
    launches = launches + 1
    let t = _ReceiverTransport(port, _WatchStub, consume owner, 59)
    port.transport = t
    transport = t
    child

  fun ref cancel(target: net.TCPConnectionActor) =>
    h.assert_true(child is target)
    cancels = cancels + 1
    match transport
    | let t: _ReceiverTransport => t.dispose()
    else h.fail("cancel without child")
    end

  fun ref report(result: _ReceiverResult) =>
    if busy then h.assert_true(_WriterFixture.held(dir))
    else
      try _WriterFixture.reopen(dir)?
      else h.fail("writer unavailable in terminal callback")
      end
    end
    results.push(result)

  fun ref step() =>
    h.assert_eq[USize](1, queued)
    queued = 0
    state.advance(this)

  fun ref open() ? =>
    var n: USize = 0
    while (queued > 0) and (n < 20) do
      step()
      n = n + 1
    end
    if queued != 0 then error end

  fun ref cancel_service() => state.stop(this, _ReceiverCancel)

  fun ref denied() =>
    try
      state.accept(this, 99)?
      h.fail("accepted another connection")
    end

  fun ref failed(reason: String) ? =>
    h.assert_eq[USize](1, results.size())
    h.assert_eq[String](reason, results(0)? as String)

  fun ref cleanup() =>
    cancel_service()
    state.failed(this)
    match transport
    | let t: _ReceiverTransport => t.dispose()
    end
    startup.dispose()

primitive \nodoc\ _ServiceFixture
  fun fresh(h: pt.TestHelper): _TestServiceFixture ? =>
    let dir = _ReceiverFixture.root(h)?
    _LedgerStorage.init(dir, _ReceiverFixture.gen()) as _Bytes
    _TestServiceFixture(h, dir)

  fun reason(op: String): String =>
    match op
    | "fire" => "setup / deadline exceeded"
    | "timer" => "setup / timer failed"
    else "receiver / cancelled"
    end
