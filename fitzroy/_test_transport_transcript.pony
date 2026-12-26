use files = "files"
use pt = "pony_test"

class \nodoc\ iso _TestTransportTranscript is pt.UnitTest
  fun name(): String => "ledger/transport/transcript"

  fun apply(h: pt.TestHelper) ? =>
    let root = _ReceiverFixture.root(h)?
    _TransportTranscript(h, root, 0)?
    _TransportTranscript(h, root, U64.max_value())?
    _TransportTranscript(h, root, 0x5555_5555_5555_5555, true)?
    let gen = recover pt.Generators.u64() end
    h.for_all[U64](gen)(
      {(sample, check)(root) =>
        try _TransportTranscript(check, root, sample)?
        else check.fail("transport schedule " + sample.string())
        end
      })?

primitive \nodoc\ _TransportTranscript
  fun apply(
    h: _SnapCheck,
    root: files.FilePath,
    schedule: U64,
    bytewise: Bool = false)
    ?
  =>
    let s = _History(files.FilePath.mkdtemp(root, "transcript")?)?
    let c = _TestTransportFixture(h, s)?
    try
      let run = _ExchangeFrames(c, schedule, bytewise)
      run.handshake()?
      let data: Array[_Bytes] val = ["".array(); [as U8: 0; 255; 7]]
      let r = _Live.seal(s.binding, 3, None, 2, 4, data)?
      _Live.expect(s, 2, r, data)
      run.records(r, data)?
      run.publish(r, true)?
      _Snapshots.read(h, s, 1, s.dir)?
      let filtered = _Live.seal(s.binding, 3, r, 5, 5, [])?
      _Live.expect(s, 5, filtered, [])
      run.publish(filtered, false)?
      run.finish(filtered)?
      _Snapshots.read(h, s, 2, s.dir)?
      _Resolution.check(h, s, 3, 2, None)?
    else error
    then c.t.dispose()
    end

class \nodoc\ _ExchangeFrames
  let c: _TestTransportFixture
  let h: _SnapCheck
  var _steps: U64
  let _bytewise: Bool

  new create(c': _TestTransportFixture, schedule: U64, bytewise: Bool) =>
    c = c'
    h = c.h
    _steps = schedule
    _bytewise = bytewise

  fun ref _split(chunks: Array[ByteSeq] val) =>
    let raw = _Join(chunks)
    let attempts = c.port.attempts.size()
    let events = c.io.attempted.size()
    let cut =
      match (_steps >> 1) and 7
      | 0 => USize(0)
      | 1 => USize(1)
      | 2 => USize(2)
      | 3 => USize(3)
      | 4 => USize(4)
      | 5 => raw.size() - 1
      else _steps.usize() % raw.size()
      end
    var pos: USize = 0
    let end' = if _bytewise then raw.size() - 1 else cut end
    while pos < end' do
      let next = if _bytewise then pos + 1 else end' end
      c.feed(raw.trim(pos, next))
      h.assert_eq[USize](attempts, c.port.attempts.size())
      h.assert_eq[USize](events, c.io.attempted.size())
      h.assert_true(c.t.link.partial.active())
      pos = next
    end
    c.feed(raw.trim(pos))
    _steps = _steps >> 4
    h.assert_false(c.t.link.partial.active())

  fun ref _roundtrip(chunks: Array[ByteSeq] val, wait: Bool): _Bytes ? =>
    let delayed = (_steps and 1) != 0
    let p = c.port
    p.mode = if delayed then "delay" else "inline" end
    let i = p.replies.size()
    _split(chunks)
    h.assert_eq[USize](i + 1, p.attempts.size())
    h.assert_true(p.locked(i)?)
    h.assert_eq[USize](c.io.done.size(), p.events(i)?)
    if delayed then
      h.assert_false(c.t.link.wait.active())
      h.assert_true(c.t.link.write_timer.active())
      c.t.sent_id(p.id)
    end
    h.assert_eq[USize](i + 1, p.replies.size())
    h.assert_true(c.t.link.idle())
    h.assert_false(c.t.link.write_timer.active())
    h.assert_eq[Bool](wait, c.t.link.wait.active())
    c.body(i)?

  fun ref handshake() ? =>
    let w = c.wire
    let raw = _roundtrip(w.hello()?, true)?
    let state = w.reply(raw)? as _ReceiverState
    h.assert_eq[U64](c.quota, state.quota)
    _CheckManifest.check(h, c.s.binding, 3, None, None, state.state)?
    h.assert_eq[USize](1, c.count("fence-publish"))
    let ready = w.reply(_roundtrip(c.decision()?, false)?)? as _ReceiverReady
    h.assert_true(ready.head is None)

  fun ref records(r: _LedgerReceipt, data: Array[_Bytes] val) ? =>
    let k = _Live.request(r)
    for (i, bytes) in data.pairs() do
      let n = i.u64() + 1
      let payload = c.live.data(k, n, 2, n, [bytes])?
      let ack = c.live.reply(_roundtrip(payload, false)?)? as _ReceiverCredit
      _LiveFixture.key(h, k, ack.request)
      h.assert_eq[U64](n, ack.sequence)
      h.assert_eq[USize](i + 1, c.count("attempt-record"))
    end

  fun ref publish(r: _LedgerReceipt, retry: Bool) ? =>
    let key = _Live.request(r)
    let times: USize = if retry then 2 else 1 end
    var i: USize = 0
    while i < times do
      let raw = _roundtrip(c.prepare(r)?, true)?
      let vote = c.live.reply(raw)? as _ReceiverYes
      _LiveFixture.key(h, key, vote.request)
      _LedgerFixture.check(h, r, vote.receipt)
      h.assert_eq[USize](r.cp_id.usize(), c.count("prepare-publish"))
      i = i + 1
    end
    _Snapshots.read(h, c.s, r.cp_id.usize() - 1, c.s.dir)?
    i = 0
    while i < times do
      let raw = _roundtrip(c.commit(r)?, false)?
      let ok = c.live.reply(raw)? as _ReceiverCommitted
      _LiveFixture.key(h, key, ok.request)
      _LedgerFixture.check(h, r, ok.receipt)
      h.assert_eq[USize](r.cp_id.usize(), c.count("head-publish"))
      i = i + 1
    end

  fun ref finish(r: _LedgerReceipt) ? =>
    let state = c.state(r)?
    let raw = _roundtrip(c.live.finish(state)?, true)?
    let ack = c.live.reply(raw)? as _ReceiverDrained
    _LedgerFixture.check(h, r, ack.head as _LedgerReceipt)
    let calls = c.port.attempts.size()
    c.port.inline_close = (_steps and 1) == 0
    _split(c.live.confirm(state)?)
    h.assert_eq[USize](calls, c.port.attempts.size())
    h.assert_eq[USize](1, c.port.closes)
    h.assert_eq[USize](0, c.port.aborts)
    if not c.port.inline_close then
      h.assert_eq[USize](0, c.port.results.size())
      h.assert_true(c.t.link.wait.active())
      c.t.closed()
    end
    h.assert_true(c.result()? is _ReceiverConfirmed)
    c.retired()?
