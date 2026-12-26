use pt = "pony_test"
use time = "time"

class \nodoc\ iso _TestTransportDeferred is pt.UnitTest
  fun name(): String => "ledger/transport/deferred"

  fun apply(h: pt.TestHelper) ? =>
    for op in ["inline"; "delay"; "refuse"; "extra"; "cap"; "split"].values() do
      _behind(h, op)?
    end
    _publish(h)?
    for lost in [true; false].values() do _confirmation(h, lost)? end

  fun _behind(h: pt.TestHelper, op: String) ? =>
    let s = _History(_ReceiverFixture.root(h)?)?
    let c = _TestTransportFixture(h, s)?
    try
      let p = c.port
      let t = c.t
      let link = t.link
      p.mode = "delay"
      c.hello()?
      let first = link.write_timer.current as time.Timer tag
      let raw = _Join(c.decision()?)
      c.feed(raw.trim(0, 2))
      if op == "cap" then
        c.feed(_LedgerFixture.bytes(0, _ReceiverProtocol.hello() + 2))
        h.assert_false(link.stopped)
        c.feed([0])
        c.failed("invalid frame")?
        h.assert_eq[USize](1, p.attempts.size())
        return
      end
      if op != "split" then c.feed(raw.trim(2)) end
      if op == "extra" then c.feed(raw) end
      t.writable()
      t.sent_id(2)
      h.assert_eq[USize](1, p.attempts.size())
      h.assert_true(first is link.write_timer.current)
      h.assert_false(link.partial.active())
      h.assert_false(link.wait.active())
      h.assert_false(link.idle())
      if op == "extra" then
        t.sent_id(1)
        c.failed("unexpected message")?
        h.assert_eq[USize](1, p.attempts.size())
        return
      end
      if op == "split" then
        t.sent_id(1)
        let wait = link.wait.current as time.Timer tag
        let partial = link.partial.current as time.Timer tag
        h.assert_false(link.write_timer.active())
        t.expired(first, true)
        c.feed(raw.trim(2, 4))
        h.assert_true(partial is link.partial.current)
        h.assert_true(wait is link.wait.current)
        t.expired(partial, true)
        c.failed("frame deadline")?
        return
      end
      p.mode = op
      t.sent_id(1)
      h.assert_eq[USize](2, p.attempts.size())
      if op != "inline" then
        let second = link.write_timer.current as time.Timer tag
        h.assert_true(first isnt second)
        t.expired(first, true)
        if op == "refuse" then
          h.assert_true(link.refused())
          p.mode = "delay"
          t.writable()
          h.assert_array_eq[U8](p.attempts(1)?, p.attempts(2)?)
        end
        h.assert_true(second is link.write_timer.current)
        t.sent_id(2)
      end
      let ready = c.wire.reply(c.body(1)?)? as _ReceiverReady
      h.assert_true(ready.head is None)
      h.assert_true(link.idle() and (not link.stopped))
      h.assert_false(link.write_timer.active() or link.wait.active())
      h.assert_eq[USize](2, p.replies.size())
      h.assert_eq[USize](1, c.count("fence-publish"))
    else error
    then c.t.dispose()
    end

  fun _publish(h: pt.TestHelper) ? =>
    let s = _History(_ReceiverFixture.root(h)?)?
    let c = _TestTransportFixture(h, s)?
    try
      let r = c.empty()?
      let k = _Live.request(r)
      c.hello()?
      c.port.mode = "delay"
      c.request(c.decision()?)
      let reply = c.wire.reply(c.body(1)?)? as _ReceiverReady
      h.assert_true(reply.head is None)
      let ready = c.port.id
      c.request(c.prepare(r)?)
      c.t.sent_id(ready - 1)
      h.assert_eq[USize](2, c.port.attempts.size())
      h.assert_eq[USize](0, c.count("prepare-publish"))
      h.assert_eq[USize](0, c.count("attempt-create"))
      c.t.sent_id(ready)
      let vote = c.live.reply(c.body(2)?)? as _ReceiverYes
      _LiveFixture.key(h, k, vote.request)
      _LedgerFixture.check(h, r, vote.receipt)
      h.assert_eq[USize](1, c.count("prepare-publish"))
      h.assert_eq[USize](1, c.count("attempt-create"))
      let yes = c.port.id
      c.request(c.commit(r)?)
      c.t.sent_id(ready)
      h.assert_eq[USize](3, c.port.attempts.size())
      h.assert_eq[USize](0, c.count("head-publish"))
      h.assert_eq[USize](0, c.count("promote"))
      _Snapshots.read(h, s, 0, s.dir)?
      c.t.sent_id(yes)
      let ok = c.live.reply(c.body(3)?)? as _ReceiverCommitted
      _LiveFixture.key(h, k, ok.request)
      _LedgerFixture.check(h, r, ok.receipt)
      h.assert_eq[USize](1, c.count("head-publish"))
      h.assert_eq[USize](1, c.count("promote"))
      c.t.sent_id(c.port.id)
      h.assert_eq[USize](4, c.port.attempts.size())
      h.assert_true(c.t.link.idle() and (not c.t.link.stopped))
      h.assert_false(c.t.link.wait.active() or c.t.link.write_timer.active())
      _Snapshots.read(h, s, 1, s.dir)?
    else error
    then c.t.dispose()
    end

  fun _confirmation(h: pt.TestHelper, lost: Bool) ? =>
    let s = _History(_ReceiverFixture.root(h)?)?
    let c = _TestTransportFixture(h, s)?
    try
      c.start()?
      let state = c.state()?
      let t = c.t
      c.port.mode = "delay"
      c.request(c.live.finish(state)?)
      let id = c.port.id
      c.request(c.live.confirm(state)?)
      t.sent_id(id - 1)
      h.assert_true(_WriterFixture.held(s.dir))
      h.assert_true(t.link.write_timer.active())
      h.assert_false(t.link.wait.active() or t.link.partial.active())
      h.assert_eq[USize](0, c.port.closes)
      if lost then
        t.closed()
        t.sent_id(id)
        c.failed("connection lost")?
        h.assert_eq[USize](0, c.port.closes)
      else
        t.sent_id(id)
        h.assert_eq[USize](1, c.port.closes)
        h.assert_eq[USize](0, c.port.results.size())
        t.closed()
        h.assert_true(c.result()? is _ReceiverConfirmed)
      end
      c.retired()?
    else error
    then c.t.dispose()
    end
