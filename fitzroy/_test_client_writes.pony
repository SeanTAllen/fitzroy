use pt = "pony_test"
use time = "time"

class \nodoc\ iso _TestClientWrites is pt.UnitTest
  fun name(): String => "ledger/client/writes"

  fun apply(h: pt.TestHelper) ? =>
    for mode in ["inline"; "delay"; "refuse"].values() do
      _nested(h, mode, false)?
      _nested(h, mode, true)?
    end
    for retry in [true; false].values() do
      let c = _TestClientFixture(h)?
      if retry then
        c.port.mode = "refuse"
        c.t.connected()
        c.port.mode = "disconnect"
        c.t.writable()
      else
        c.port.mode = "disconnect"
        c.t.connected()
      end
      c.failed("write failed")?
    end
    _retry(h)?

  fun _retry(h: pt.TestHelper) ? =>
    let c = _TestClientFixture(h)?
    try
      let t = c.t
      let port = c.port
      let turn = c.ready()?
      let parts: Array[ByteSeq] val = ["xy"; ""; [as U8: 0; 255]]
      port.mode = "refuse"
      t.record(turn, 2, parts)
      let link = t.link
      let first = link.write_timer.current as time.Timer tag
      h.assert_true(link.refused())
      t.writable()
      h.assert_true(link.refused())
      h.assert_true(first is link.write_timer.current)
      port.mode = "delay"
      t.writable()
      h.assert_false(link.refused())
      t.writable()
      h.assert_eq[USize](5, port.attempts.size())
      h.assert_eq[USize](3, port.sent.size())
      let offered = port.attempts(2)?
      for i in [as USize: 2; 3; 4].values() do
        let chunks = port.attempts(i)?
        h.assert_array_eq[U8](_Join(offered), _Join(chunks))
        _CheckScatter(h, parts, chunks)?
      end
      let id = port.id
      t.sent_id(id - 1)
      t.sent_id(id + 1)
      h.assert_true(first is link.write_timer.current)
      h.assert_false(link.wait.active())
      c.reply(c.live.credit(c.key(), 1)?)
      h.assert_eq[USize](1, port.turns.size())
      t.sent_id(id)
      t.sent_id(id)
      h.assert_eq[USize](2, port.turns.size())
      h.assert_true(port.turns(1)?.event is _OutputCredited)
      c.idle()
    else error
    then c.t.dispose()
    end

  fun _nested(h: pt.TestHelper, mode: String, drain: Bool) ? =>
    let c = _TestClientFixture(h)?
    try
      let t = c.t
      let port = c.port
      if drain then
        let turn = c.ready()?
        port.mode = "delay"
        t.finish(turn, 0)
        c.reply(c.live.drained(c.state()?)?)
      else
        port.mode = "delay"
        t.connected()
        c.reply(c.wire.state(c.state()?, 61)?)
      end
      let write = t.link.write_timer
      let old = write.current as time.Timer tag
      let count = port.attempts.size()
      let id = port.id
      port.mode = mode
      t.sent_id(id)
      h.assert_eq[USize](count + 1, port.attempts.size())
      h.assert_true(old isnt write.current)
      t.expired(old, true)
      t.expired(old, false)
      t.sent_id(id)
      if mode != "inline" then
        h.assert_false(t.link.wait.active())
        h.assert_eq[USize](0, port.closes)
        let fresh = write.current as time.Timer tag
        if mode == "refuse" then
          h.assert_eq[USize](id, port.id)
          port.mode = "delay"
          t.writable()
          h.assert_true(fresh is write.current)
        end
        t.sent_id(port.id)
      end
      h.assert_eq[USize](id + 1, port.id)
      h.assert_false(write.active())
      h.assert_true(t.link.wait.active())
      if drain then
        h.assert_eq[USize](1, port.closes)
        t.closed()
        h.assert_true(c.result()? is _OutputFinished)
      else
        c.reply(c.wire.ready(c.state()?)?)
        port.turns(0)?.event as _OutputReady
        c.idle()
      end
    else error
    then c.t.dispose()
    end
