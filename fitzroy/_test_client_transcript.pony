use pt = "pony_test"

class \nodoc\ iso _TestClientTranscript is pt.UnitTest
  fun name(): String => "ledger/client/transcript"

  fun apply(h: pt.TestHelper) ? =>
    _ClientTranscript(h, 0, 0)?
    _ClientTranscript(h, U64.max_value(), 4)?
    _ClientTranscript(h, 0xaaaa_aaaa, 1, true)?
    let gen =
      recover val
        pt.Generators.zip2[U64, USize](
          pt.Generators.u64(), pt.Generators.usize(0, 300))
      end
    h.for_all[(U64, USize)](gen)(
      {(sample, check) ? => _ClientTranscript(check, sample._1, sample._2)? })?

class \nodoc\ _ClientTranscript
  embed _c: _TestClientFixture
  let _h: _SnapCheck
  let _cut: USize
  let _bytewise: Bool
  var _schedule: U64
  var _index: USize = 0
  var _events: USize = 0

  new create(
    h: _SnapCheck,
    schedule: U64,
    cut: USize,
    bytewise: Bool = false)
    ?
  =>
    _h = h
    _schedule = schedule
    _cut = cut
    _bytewise = bytewise
    _c = _TestClientFixture(h)?
    try _run()? else error then _c.t.dispose() end

  fun ref _run() ? =>
    let c = _c
    let t = c.t
    let w = c.wire
    let live = c.live
    _mode()
    t.connected()
    let hello = _ReceiverWire.open(_body(_ReceiverProtocol.hello())?)?
    _h.assert_true(hello.binding.matches(c.b))
    _h.assert_eq[U64](3, hello.session)
    _exchange(w.state(c.state()?, 61)?, false)?
    let saved = w.decision(_body(_ReceiverProtocol.decision())?)?
    _h.assert_true(saved.receipt is None)
    _exchange(w.ready(c.state()?)?)?
    let ready = _turn()?.event as _OutputReady
    _h.assert_eq[U64](0, ready.position())
    _h.assert_eq[U64](61, ready.quota)
    _h.assert_true(ready.can_advance())

    let left: _Bytes = [0; 255]
    let parts: Array[ByteSeq] val = [left; ""; "abc"]
    _record(1, [])?
    _record(2, parts)?
    let raw: _Bytes = [0; 255; 97; 98; 99]
    let r = _Live.seal(c.b, 3, None, 2, 4, ["".array(); raw])?
    _publish(r)?
    let filtered = _Live.seal(c.b, 3, r, 7, 7, [])?
    _publish(filtered)?
    let head = c.state(filtered)?
    t.finish(_turn()?, 7)
    let finish = live.request(_body()?)? as _ReceiverEnd
    _LedgerFixture.check(_h, filtered, finish.head as _LedgerReceipt)
    _exchange(live.drained(head)?, false)?
    let confirm = live.request(_body()?)? as _ReceiverConfirm
    _LedgerFixture.check(_h, filtered, confirm.head as _LedgerReceipt)
    if not c.t.link.idle() then
      _h.assert_eq[USize](0, c.port.closes)
      c.t.sent_id(c.port.id)
    end
    _h.assert_eq[USize](1, c.port.closes)
    _h.assert_eq[USize](0, c.port.results.size())
    _h.assert_eq[USize](0, c.port.aborts)
    t.closed()
    _h.assert_true(c.result()? is _OutputFinished)
    c.retired()?

  fun ref _record(seq: U64, parts: Array[ByteSeq] val) ? =>
    _c.t.record(_turn()?, 2, parts)
    let data = _c.live.request(_body()?)? as _ReceiverData
    _LiveFixture.key(_h, _c.key(), data.request)
    _h.assert_eq[U64](seq, data.sequence)
    _h.assert_eq[U64](2, data.frame)
    _h.assert_eq[U64](seq, data.ordinal)
    _h.assert_array_eq[U8](_Join(parts), data.body)
    _CheckScatter(_h, parts, _c.port.sent(_index)?)?
    _exchange(_c.live.credit(_c.key(), seq)?)?
    _h.assert_true(_turn()?.event is _OutputCredited)

  fun ref _publish(r: _LedgerReceipt) ? =>
    let live = _c.live
    let key = _Live.request(r)
    _c.t.prepare(_turn()?, r.cp_id, r.position)
    let request = live.request(_body()?)? as _ReceiverPrepare
    _LiveFixture.key(_h, key, request.request)
    _LedgerFixture.check(_h, r, request.receipt)
    _exchange(live.yes(key, r)?)?
    let prepared = _turn()?.event as _OutputPrepared
    _LedgerFixture.check(_h, r, prepared.receipt)
    _c.t.commit(_turn()?, _Live.decision(r)?)
    let commit = live.request(_body()?)? as _LiveCommit
    _LiveFixture.key(_h, key, commit.request)
    _LedgerFixture.check(_h, r, commit.receipt)
    _exchange(live.committed(key, r)?)?
    let ack = _turn()?.event as _OutputCommitted
    _LedgerFixture.check(_h, r, ack.receipt)
    _h.assert_eq[U64](r.position, ack.ready.position())
    _h.assert_eq[U64](61, ack.ready.quota)
    _h.assert_true(ack.ready.can_advance())

  fun _body(limit: USize = _ReceiverProtocol.request_live()): _Bytes ? =>
    _h.assert_eq[USize](_index + 1, _c.port.sent.size())
    let parser = _Frames(limit)
    for chunk in _c.port.sent(_index)?.values() do parser.append(chunk) end
    let bytes = parser.next() as _Bytes
    _h.assert_true(parser.empty())
    bytes

  fun _turn(): _OutputTurn ? =>
    _c.idle()
    _c.port.turns(_events - 1)?

  fun ref _mode() =>
    _c.port.mode = if (_schedule and 3) == 0 then "inline" else "delay" end

  fun ref _exchange(reply: Array[ByteSeq] val, event: Bool = true) ? =>
    let packet = _Join(reply)
    let t = _c.t
    let p = _c.port
    let id = p.id
    let early = (_schedule and 1) != 0
    let cut = _cut % packet.size()
    _schedule = _schedule >> 2
    _mode()
    _h.assert_true(t.readable())
    if cut > 0 then _c.feed(packet.trim(0, cut)) end
    if (not early) and (not t.link.idle()) then t.sent_id(id) end
    _h.assert_eq[USize](_events, p.turns.size())
    _h.assert_eq[USize](_index + 1, p.attempts.size())
    if _bytewise then
      var n = cut
      while n < packet.size() do
        _h.assert_eq[USize](_events, p.turns.size())
        _h.assert_eq[USize](_index + 1, p.attempts.size())
        _c.feed(packet.trim(n, n + 1))
        n = n + 1
      end
    else _c.feed(packet.trim(cut))
    end
    if early then
      _h.assert_eq[USize](_events, p.turns.size())
      _h.assert_eq[USize](_index + 1, p.attempts.size())
      _h.assert_false(t.readable())
      t.sent_id(id)
    end
    _index = _index + 1
    if event then
      _events = _events + 1
      _h.assert_eq[USize](_index, p.attempts.size())
      if _events > 1 then
        _h.assert_true(p.turns(_events - 1)? isnt p.turns(_events - 2)?)
      end
    else _h.assert_eq[USize](_index + 1, p.attempts.size())
    end
    _h.assert_eq[USize](_events, p.turns.size())
