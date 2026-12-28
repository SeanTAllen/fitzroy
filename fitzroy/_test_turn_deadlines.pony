use pt = "pony_test"
use time = "time"

class \nodoc\ iso _TestTurnDeadlines is pt.UnitTest
  fun name(): String => "committed/coord/turns/deadlines"

  fun apply(h: pt.TestHelper) ? =>
    for mode in ["reply"; "partial"; "failed"; "write"; "close"].values() do
      _clock(h, mode)?
    end
    for mode in
      [ "local"
        "refused"
        "heartbeat"
        "queued"
        "early"
        "trailing"
        "unread"
        "bad"
        "middle"
        "terminal" ].values()
    do
      _unexpected(h, mode)?
    end

  fun _clock(h: pt.TestHelper, mode: String) ? =>
    let s = _TestTurns.connector(h)
    let t = s.turns()?
    try
      match mode
      | "reply" | "partial" =>
        t.await_peer()
        let first = t.link.wait.current as time.Timer tag
        let busy = _TestTurns.busy()?
        s.feed(_Join([busy; busy; [as U8: 0]]))?
        let partial = t.link.partial.current as time.Timer tag
        let next = t.link.wait.current as time.Timer tag
        h.assert_true(next isnt first)
        t.expired(first, true)
        s.feed([0])?
        h.assert_true(t.link.wait.current is next)
        h.assert_true(t.link.partial.current is partial)
        if mode == "reply" then
          t.expired(next, true)
          s.failure("peer / reply deadline exceeded")?
        else
          t.expired(partial, true)
          s.failure("peer / frame deadline exceeded")?
        end
      | "failed" =>
        t.begin_local()
        t.expired(t.link.wait.current as time.Timer tag, false)
        s.failure("peer / timer failed")?
      | "write" =>
        t.begin_local()
        s.mode = "delay"
        s.tick()?
        t.offer(_TestTurns.chunks()?)
        let write = t.link.write_timer.current as time.Timer tag
        t.expired(write, true)
        h.assert_eq[USize](1, s.attempts.size())
        s.failure("peer / write deadline exceeded")?
      | "close" =>
        s.immediate = false
        t.begin_local()
        t.terminal(_CoordConfirm(7, 3, 5))
        h.assert_eq[USize](1, s.closes)
        s.tick()?
        s.failure("peer / close deadline exceeded")?
      end
      h.assert_eq[USize](1, s.aborts)
    else
      h.fail("deadline " + mode)
      error
    then t.fail("done")
    end

  fun _unexpected(h: pt.TestHelper, mode: String) ? =>
    let s = _TestTurns.connector(h)
    let t = s.turns()?
    try
      t.begin_local()
      s.mode = "delay"
      let credit = _TestTurns.credit()?
      let bad = _Join(_PairListenerCodec.encode(_CoordBusy(7, 2))?)
      match mode
      | "local" => s.feed([0])?
      | "refused" =>
        s.mode = "refuse"
        t.offer(_TestTurns.chunks()?)
        s.feed([0])?
      | "heartbeat" | "queued" =>
        s.tick()?
        if mode == "queued" then t.offer(_TestTurns.chunks()?) end
        s.feed([0])?
      | "terminal" =>
        t.terminal(_CoordConfirm(7, 3, 5))
        s.feed([0])?
      else
        t.offer(_TestTurns.chunks()?)
        match mode
        | "bad" => s.feed(bad)?
        | "middle" => s.feed(_Join([_TestTurns.busy()?; bad; credit]))?
        | "trailing" => s.feed(_Join([credit; [as U8: 0]]))?
        else
          if mode == "unread" then t.sent_id(1) end
          s.feed(credit)?
          s.feed([0])?
        end
      end
      s.failure("peer / unexpected message")?
      h.assert_eq[USize](1, s.aborts)
    else
      h.fail("unexpected " + mode)
      error
    then t.fail("done")
    end
