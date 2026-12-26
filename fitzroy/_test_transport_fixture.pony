use net = "net"
use time = "time"

class \nodoc\ _TestTransportFixture
  let h: _SnapCheck
  let s: _History
  let quota: U64
  embed io: _ResolutionProbe
  embed port: _TestReceiverPort
  embed wire: _ReceiverWire
  embed live: _LiveWire
  embed t: _ReceiverTransport

  new create(
    h': _SnapCheck,
    s': _History,
    epoch: U64 = 3,
    quota': U64 = 59,
    autostart: Bool = true)
    ?
  =>
    h = h'
    s = s'
    quota = quota'
    io = _ResolutionProbe(s.dir)
    port = _TestReceiverPort(h, s.dir, io)
    wire = _ReceiverWire(s.binding, epoch)?
    live = _LiveWire(wire)
    let owner = _Resolution.open(s.dir, io)?
    t = _ReceiverTransport(port, _WatchStub, owner, quota)
    port.transport = t
    if autostart then t.started() end

  fun ref feed(buf: _Bytes) =>
    let data: Array[U8] iso = recover buf.clone() end
    h.assert_true(t.receive(consume data) is net.YieldReading)

  fun ref request(chunks: Array[ByteSeq] val) => feed(_Join(chunks))

  fun body(i: USize): _Bytes ? =>
    let parser = _Frames(_ReceiverProtocol.reply())
    parser.append(port.replies(i)?)
    let frame = parser.next() as _Bytes
    h.assert_true(parser.empty())
    frame

  fun decision(head: (_LedgerReceipt | None) = None): Array[ByteSeq] val ? =>
    let b = wire.binding
    let e = wire.session
    match \exhaustive\ head
    | None => wire.resolve(_WorkerDecision.genesis(b, e))?
    | let r: _LedgerReceipt =>
      wire.resolve(_WorkerDecision.checkpoint(b, e, r))?
    end

  fun ref hello(head: (_LedgerReceipt | None) = None, next: _LedgerNext = None)
    ?
  =>
    request(wire.hello()?)
    let reply = wire.reply(body(0)?)? as _ReceiverState
    h.assert_eq[U64](quota, reply.quota)
    _CheckManifest.check(h, s.binding, wire.session, head, next, reply.state)?
    h.assert_true(io.completed("fence-publish"))

  fun ref start() ? =>
    hello()?
    request(decision()?)
    let ready = wire.reply(body(1)?)? as _ReceiverReady
    h.assert_true(ready.head is None)
    h.assert_false(t.link.wait.active())

  fun ref empty(): _LedgerReceipt ? =>
    let r = _Live.seal(s.binding, wire.session, None, 1, 1, [])?
    _Live.expect(s, 1, r, [])
    r

  fun prepare(r: _LedgerReceipt): Array[ByteSeq] val ? =>
    live.prepare(_Live.request(r), r)?

  fun commit(r: _LedgerReceipt): Array[ByteSeq] val ? =>
    live.commit(_Live.decision(r)?)?

  fun state(head: (_LedgerReceipt | None) = None): _LedgerState ? =>
    _RestoreLedger(s.binding, wire.session, head, None) as _LedgerState

  fun count(op: String): USize =>
    var n: USize = 0
    for event in io.done.values() do
      if event == op then n = n + 1 end
    end
    n

  fun ref result(): _ReceiverResult ? =>
    h.assert_true(t.link.stopped)
    h.assert_eq[USize](1, port.results.size())
    port.results(0)?

  fun ref failed(text: String) ? =>
    let err = result()? as String
    h.assert_true(err.contains(text), err)

  fun ref retired() ? =>
    let owner = _Resolution.open(s.dir)?
    let calls = port.attempts.size()
    let stops = port.closes + port.aborts
    let token = port.id + 1
    let wait = t.link.wait.current
    let fragment = t.link.partial.current
    let write = t.link.write_timer.current
    io.reset()
    for fired in [true; false].values() do
      match t.link.wait.current
      | let timer: time.Timer tag => t.expired(timer, fired)
      end
      t.started()
      t.accepted(token)
      t.sent_id(token)
      t.writable()
      h.assert_true(t.receive(recover [as U8: 0] end) is net.KeepReading)
      t.closed()
      t.dispose()
      h.assert_true(wait is t.link.wait.current)
      h.assert_true(fragment is t.link.partial.current)
      h.assert_true(write is t.link.write_timer.current)
    end
    h.assert_true(t.link.output.expired(true) is None)
    h.assert_eq[USize](1, port.results.size())
    h.assert_eq[USize](calls, port.attempts.size())
    h.assert_eq[USize](stops, port.closes + port.aborts)
    h.assert_true(_WriterFixture.held(s.dir))
    io.idle(h)
    owner.dispose()
