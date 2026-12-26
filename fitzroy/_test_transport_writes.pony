use pt = "pony_test"
use time = "time"

class \nodoc\ iso _TestTransportWrites is pt.UnitTest
  fun name(): String => "ledger/transport/writes"

  fun apply(h: pt.TestHelper) ? =>
    for op in ["retry"; "input"; "disconnect"; "later"; "lost"].values() do
      _offer(h, op)?
    end
    for published in [false; true].values() do
      for timeout in [true; false].values() do _lose(h, published, timeout)? end
    end

  fun _offer(h: pt.TestHelper, op: String) ? =>
    let s = _History(_ReceiverFixture.root(h)?)?
    let c = _TestTransportFixture(h, s)?
    try
      let p = c.port
      let t = c.t
      p.mode =
        match op
        | "disconnect" | "lost" => op
        else "refuse"
        end
      c.request(c.wire.hello()?)
      if op == "lost" then
        h.assert_eq[USize](1, p.replies.size())
        h.assert_false(t.link.write_timer.active())
        c.failed("connection lost")?
      elseif op == "disconnect" then
        c.failed("write failed")?
      else
        let timer = t.link.write_timer.current as time.Timer tag
        t.writable()
        h.assert_eq[USize](2, p.attempts.size())
        h.assert_eq[USize](0, p.replies.size())
        h.assert_array_eq[U8](p.attempts(0)?, p.attempts(1)?)
        h.assert_true(t.link.refused())
        h.assert_true(timer is t.link.write_timer.current)
        match op
        | "input" =>
          c.request(c.decision()?)
          c.failed("unexpected message")?
        | "later" =>
          p.mode = "disconnect"
          t.writable()
          c.failed("write failed")?
        else
          p.mode = "delay"
          t.writable()
          h.assert_eq[USize](1, p.replies.size())
          h.assert_array_eq[U8](p.attempts(0)?, p.replies(0)?)
          h.assert_true(timer is t.link.write_timer.current)
          t.sent_id(p.id)
          h.assert_false(t.link.write_timer.active())
          h.assert_true(t.link.wait.active())
          t.closed()
          c.failed("connection lost")?
        end
      end
      h.assert_eq[USize](1, c.count("fence-publish"))
      c.retired()?
      _Resolution.check(h, s, 3, 0, None)?
    else error
    then c.t.dispose()
    end

  fun _lose(h: pt.TestHelper, published: Bool, timeout: Bool) ? =>
    let s = _History(_ReceiverFixture.root(h)?)?
    let c = _TestTransportFixture(h, s)?
    try
      let r = c.empty()?
      c.start()?
      if published then c.request(c.prepare(r)?) end
      c.port.mode = "delay"
      if not published then c.request(c.prepare(r)?) end
      c.request(c.commit(r)?)
      let t = c.t
      let timer = t.link.write_timer.current as time.Timer tag
      h.assert_false(t.link.wait.active())
      if timeout then
        t.expired(timer, true)
        c.failed("write deadline")?
      else
        t.closed()
        c.failed("connection lost")?
      end
      t.sent_id(c.port.id)
      let cut: USize = if published then 1 else 0 end
      h.assert_eq[USize](cut, c.count("promote"))
      h.assert_eq[USize](cut, c.count("head-publish"))
      c.retired()?
      let head = if published then r end
      let next = if not published then _LedgerPrepared(r) end
      let at = if not published then _AtAttempt end
      _Resolution.check(h, s, 3, cut, next, at)?
      let retry = _TestTransportFixture(h, s, 4)?
      try
        retry.hello(head, next)?
        retry.request(retry.decision(r)?)
        let ready = retry.wire.reply(retry.body(1)?)? as _ReceiverReady
        _LedgerFixture.check(h, r, ready.head as _LedgerReceipt)
        h.assert_eq[USize](1 - cut, retry.count("head-publish"))
      else error
      then retry.t.dispose()
      end
      _Resolution.check(h, s, 4, 1, None)?
    else error
    then c.t.dispose()
    end
