use pt = "pony_test"
use time = "time"

class \nodoc\ iso _TestClientDeadlines is pt.UnitTest
  fun name(): String => "ledger/client/deadlines"

  fun apply(h: pt.TestHelper) ? =>
    h.assert_eq[U64](30_000, _OutputDeadline.connect_ms())
    h.assert_eq[U64](300, _OutputDeadline.reply())
    h.assert_eq[U64](30, _OutputDeadline.close())
    for fired in [true; false].values() do
      for which in ["partial"; "reply"; "write"; "close"; "refused"].values() do
        _expire(h, which, fired)?
      end
      _split(h, fired)?
    end

  fun _expire(h: pt.TestHelper, which: String, fired: Bool) ? =>
    let c = _TestClientFixture(h)?
    try
      let t = c.t
      let link = t.link
      let reason =
        match which
        | "close" =>
          c.drain()?
          h.assert_eq[USize](1, c.port.closes)
          h.assert_eq[USize](0, c.port.results.size())
          t.expired(link.wait.current as time.Timer tag, fired)
          "close deadline"
        | "refused" =>
          c.port.mode = "refuse"
          t.connected()
          t.expired(link.write_timer.current as time.Timer tag, fired)
          "write deadline"
        | "write" =>
          c.port.mode = "delay"
          t.connected()
          let first = link.write_timer.current as time.Timer tag
          c.reply(c.wire.state(c.state()?, 61)?)
          h.assert_false(link.partial.active() or link.wait.active())
          h.assert_true(first is link.write_timer.current)
          t.expired(first, fired)
          "write deadline"
        else
          t.connected()
          let wait = link.wait.current as time.Timer tag
          c.feed([0])
          if which == "reply" then
            t.expired(wait, fired)
            "reply deadline"
          else
            t.expired(link.partial.current as time.Timer tag, fired)
            "frame deadline"
          end
        end
      c.failed(if fired then reason else "timer failed" end)?
      h.assert_eq[USize](1, c.port.aborts)
    else error
    then c.t.dispose()
    end

  fun _split(h: pt.TestHelper, fired: Bool) ? =>
    let c = _TestClientFixture(h)?
    try
      let t = c.t
      let link = t.link
      c.port.mode = "delay"
      t.connected()
      let write = link.write_timer.current as time.Timer tag
      let bytes = _Join(c.wire.state(c.state()?, 61)?)
      c.feed(bytes.trim(0, 1))
      let part = link.partial.current as time.Timer tag
      c.feed(bytes.trim(1, 4))
      h.assert_false(link.wait.active())
      t.sent_id(c.port.id)
      h.assert_false(link.write_timer.active())
      let wait = link.wait.current as time.Timer tag
      t.expired(write, fired)
      c.feed(bytes.trim(4, 5))
      h.assert_true(part is link.partial.current)
      h.assert_true(wait is link.wait.current)
      c.port.mode = "inline"
      c.feed(bytes.trim(5))
      h.assert_false(link.partial.active())
      let next = link.wait.current as time.Timer tag
      h.assert_true(next isnt wait)
      t.expired(part, fired)
      t.expired(wait, fired)
      h.assert_true(next is link.wait.current)
      c.reply(c.wire.ready(c.state()?)?)
      t.expired(next, fired)
      c.idle()
    else error
    then c.t.dispose()
    end
