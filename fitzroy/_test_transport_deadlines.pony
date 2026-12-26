use pt = "pony_test"
use time = "time"

class \nodoc\ iso _TestTransportDeadlines is pt.UnitTest
  fun name(): String => "ledger/transport/deadlines"

  fun apply(h: pt.TestHelper) ? =>
    let d = _ReceiverDeadline
    h.assert_true(d(_AwaitConnection) is None)
    h.assert_true(d(_AwaitLive) is None)
    h.assert_eq[U64](300, d(_AwaitCommit) as U64)
    let reject = _ReceiverFailure(_LedgerInvalid, "bad", None)
    for phase in
      [ _AwaitGreeting; _AwaitDecision; _AwaitConfirmation
        _ReceiverConfirmed; reject ].values()
    do
      h.assert_eq[U64](30, d(phase) as U64)
    end
    for op in
      [ "hello"; "partial"; "decision"; "commit"; "repeat"
        "confirm"; "close"; "refuse"; "delay"; "live" ].values()
    do
      _deadline(h, op, true)?
      _deadline(h, op, false)?
    end

  fun _deadline(h: pt.TestHelper, op: String, fired: Bool) ? =>
    let s = _History(_ReceiverFixture.root(h)?)?
    let c = _TestTransportFixture(h, s)?
    try
      let t = c.t
      let link = t.link
      let greeting = link.wait.current as time.Timer tag
      let expected =
        match op
        | "hello" | "partial" =>
          c.feed([0])
          let part = link.partial.current as time.Timer tag
          c.feed([0])
          h.assert_true(greeting is link.wait.current)
          h.assert_true(part is link.partial.current)
          if op == "hello" then
            t.expired(greeting, fired)
            "deadline exceeded"
          else
            t.expired(part, fired)
            "frame deadline"
          end
        | "refuse" | "delay" =>
          c.port.mode = op
          c.request(c.wire.hello()?)
          h.assert_false(link.wait.active())
          t.expired(link.write_timer.current as time.Timer tag, fired)
          "write deadline"
        | "live" =>
          c.start()?
          h.assert_false(link.wait.active())
          c.feed([0; 0; 0; 7])
          t.expired(link.partial.current as time.Timer tag, fired)
          "frame deadline"
        else
          _wait(h, c, op)?
          let token = link.wait.current as time.Timer tag
          t.expired(greeting, true)
          t.expired(greeting, false)
          h.assert_true(token is link.wait.current)
          h.assert_false(link.stopped)
          t.expired(token, fired)
          "deadline exceeded"
        end
      c.failed(if fired then expected else "timer failed" end)?
      h.assert_eq[USize](1, c.port.aborts)
      c.retired()?
    else error
    then c.t.dispose()
    end

  fun _wait(h: pt.TestHelper, c: _TestTransportFixture, op: String) ? =>
    if op == "decision" then
      c.hello()?
      return
    end
    c.start()?
    if (op == "commit") or (op == "repeat") then
      let prepare = c.prepare(c.empty()?)?
      c.request(prepare)
      if op == "repeat" then
        let t = c.t
        let vote = t.link.wait.current as time.Timer tag
        c.port.mode = "delay"
        c.request(prepare)
        t.expired(vote, true)
        h.assert_false(t.link.wait.active() or t.link.stopped)
        t.sent_id(c.port.id)
        t.expired(vote, false)
        h.assert_true(vote isnt t.link.wait.current)
        h.assert_eq[USize](1, c.count("prepare-publish"))
      end
    else
      let state = c.state()?
      c.request(c.live.finish(state)?)
      if op == "close" then c.request(c.live.confirm(state)?) end
    end
