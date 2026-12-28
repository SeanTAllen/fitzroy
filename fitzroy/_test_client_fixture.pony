use net = "net"
use time = "time"

class \nodoc\ _TestClientFixture
  let h: _SnapCheck
  let b: _LedgerBinding
  embed port: _TestClientPort
  embed wire: _ReceiverWire
  embed live: _LiveWire
  embed t: _OutputTransport

  new create(
    h': _SnapCheck,
    epoch: U64 = 3,
    saved: (_WorkerDecision | None) = None)
    ?
  =>
    h = h'
    b = _SegmentFixture.binding()?
    port = _TestClientPort(h)
    wire = _ReceiverWire(b, epoch)?
    live = _LiveWire(wire)
    let decision =
      match saved
      | let d: _WorkerDecision => d
      else _WorkerDecision.genesis(b, epoch)
      end
    t = _OutputTransport(port, _WatchStub, _ReceiverWire(b, epoch)?, decision)
    port.transport = t
    // A pending timer can keep the runtime alive if the test exits early.
    h.dispose_when_done(t.link.timers())

  fun state(
    head: (_LedgerReceipt | None) = None,
    next: _LedgerNext = None)
    : _LedgerState ?
  =>
    _RestoreLedger(b, wire.session, head, next) as _LedgerState

  fun key(cp: U64 = 1): _LedgerRequest =>
    _LedgerRequest(b, wire.session, cp)

  fun ref feed(bytes: _Bytes) =>
    let data: Array[U8] iso = recover bytes.clone() end
    h.assert_true(t.receive(consume data) is net.KeepReading)

  fun ref reply(chunks: Array[ByteSeq] val) => feed(_Join(chunks))

  fun ref ready(quota: U64 = 61): _OutputTurn ? =>
    t.connected()
    reply(wire.state(state()?, quota)?)
    reply(wire.ready(state()?)?)
    let turn = port.turns(0)?
    let ok = turn.event as _OutputReady
    h.assert_eq[U64](quota, ok.quota)
    turn

  fun ref drain() ? =>
    let turn = ready()?
    t.finish(turn, 0)
    reply(live.drained(state()?)?)

  fun idle() =>
    h.assert_false(t.link.stopped)
    h.assert_true(t.link.idle())
    h.assert_false(t.link.write_timer.active())
    h.assert_false(t.link.partial.active())
    h.assert_false(t.link.wait.active())
    h.assert_eq[USize](0, port.results.size())

  fun result(): _OutputResult ? =>
    h.assert_true(t.link.stopped)
    h.assert_eq[USize](1, port.results.size())
    port.results(0)?

  fun ref failed(reason: String) ? =>
    let err = result()? as String
    h.assert_true(err.contains(reason), err)
    retired()?

  fun ref retired() ? =>
    let original = result()?
    let calls = port.attempts.size()
    let n = port.turns.size()
    let closes = port.closes
    let aborts = port.aborts
    for fired in [true; false].values() do
      for slot in [t.link.wait; t.link.partial; t.link.write_timer].values() do
        match slot.current
        | let timer: time.Timer tag => t.expired(timer, fired)
        end
      end
      t.connected()
      t.accepted(port.id + 1)
      t.sent_id(port.id)
      t.sent_id(port.id + 1)
      t.writable()
      feed([0])
      t.connection_failed(net.ConnectionFailedTCP)
      t.closed()
      t.dispose()
      let turn = _OutputTurn(_OutputCredited)
      t.record(turn, 1, [])
      t.prepare(turn, 1, 1)
      t.commit(turn, _Live.decision(_LedgerFixture.first(b, wire.session))?)
      t.finish(turn, 0)
    end
    h.assert_true(t.link.output.expired(true) is None)
    h.assert_true(result()? is original)
    h.assert_eq[USize](calls, port.attempts.size())
    h.assert_eq[USize](n, port.turns.size())
    h.assert_eq[USize](closes, port.closes)
    h.assert_eq[USize](aborts, port.aborts)

primitive \nodoc\ _ClientAwait
  fun apply(c: _TestClientFixture, op: String): _Bytes ? =>
    let t = c.t
    let w = c.wire
    let live = c.live
    if (op == "hello") or (op == "resolve") then
      t.connected()
      let report = w.state(c.state()?, 61)?
      if op == "hello" then return _Join(report) end
      c.reply(report)
      return _Join(w.ready(c.state()?)?)
    end
    let turn = c.ready()?
    if op == "end" then
      t.finish(turn, 0)
      return _Join(live.drained(c.state()?)?)
    end
    let key = c.key()
    t.record(turn, 2, ["x"])
    let credit = live.credit(key, 1)?
    if op == "data" then return _Join(credit) end
    c.reply(credit)
    let r = _Live.seal(c.b, w.session, None, 2, 4, ["x".array()])?
    t.prepare(c.port.turns(1)?, 1, 4)
    let yes = live.yes(key, r)?
    if op == "prepare" then return _Join(yes) end
    c.reply(yes)
    if op != "commit" then error end
    t.commit(c.port.turns(2)?, _Live.decision(r)?)
    _Join(live.committed(key, r)?)
