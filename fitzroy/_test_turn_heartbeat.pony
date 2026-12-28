use pt = "pony_test"
use time = "time"

class \nodoc\ iso _TestTurnHeartbeat is pt.UnitTest
  fun name(): String => "committed/coord/turns/heartbeat"

  fun apply(h: pt.TestHelper) ? =>
    _refused(h)?
    _rearm(h)?
    _invalid(h)?
    _disconnect(h)?
    for mode in ["inline"; "refuse"; "delay"; "disconnect"].values() do
      _queued(h, mode)?
    end

  fun _refused(h: pt.TestHelper) ? =>
    let s = _TestTurns.connector(h)
    let t = s.turns()?
    try
      s.mode = "refuse"
      t.begin_local()
      s.tick()?
      let original = t.link.write_timer.current as time.Timer tag
      t.writable()
      h.assert_true(t.link.refused())
      h.assert_false(t.readable())
      let chunks = _TestTurns.chunks()?
      t.offer(chunks)
      h.assert_eq[USize](2, s.attempts.size())
      h.assert_array_eq[U8](_TestTurns.busy()?, _Join(s.attempts(1)?))
      t.writable()
      h.assert_true(s.attempts(2)? is chunks)
      h.assert_true(t.link.write_timer.current is original)
      s.mode = "inline"
      t.writable()
      h.assert_true(s.attempts(3)? is chunks)
      h.assert_true(t.readable())
      t.expired(original, true)
      s.feed(_TestTurns.credit()?)?
      t.take() as _PairIncoming[_ToConnector]
    else error
    then t.fail("done")
    end

  fun _rearm(h: pt.TestHelper) ? =>
    let s = _TestTurns.listener(h)
    let t = s.turns()?
    try
      t.begin_local()
      s.mode = "refuse"
      s.tick()?
      s.mode = "delay"
      t.writable()
      h.assert_false(t.link.wait.active())
      h.assert_false(t.readable())
      t.sent_id(1)
      h.assert_false(t.readable())
      s.beat = _CoordBusy(8, 9)
      s.mode = "inline"
      s.tick()?
      h.assert_eq[USize](3, s.attempts.size())
      let expected = _Join(_PairListenerCodec.encode(s.beat)?)
      h.assert_array_eq[U8](expected, _Join(s.attempts(2)?))
      h.assert_true(t.link.wait.active())
      h.assert_false(t.link.write_timer.active())
      t.control(_CoordCredit(7, 3))
      h.assert_true(t.readable())
      h.assert_true(t.take() is None)
    else error
    then t.fail("done")
    end

  fun _queued(h: pt.TestHelper, mode: String) ? =>
    let s = _TestTurns.listener(h)
    let t = s.turns()?
    try
      s.mode = "delay"
      t.begin_local()
      s.tick()?
      let original = t.link.write_timer.current as time.Timer tag
      t.control(_CoordCredit(7, 3))
      t.sent_id(12)
      h.assert_false(t.readable())
      h.assert_eq[USize](1, s.attempts.size())
      s.mode = mode
      t.sent_id(1)
      t.sent_id(1)
      h.assert_eq[USize](2, s.attempts.size())
      h.assert_array_eq[U8](_TestTurns.credit()?, _Join(s.attempts(1)?))
      t.expired(original, true)
      match mode
      | "disconnect" =>
        s.failure("peer / write failed")?
        return
      | "delay" | "refuse" =>
        let next = t.link.write_timer.current as time.Timer tag
        h.assert_true(next isnt original)
        if mode == "refuse" then
          h.assert_false(t.readable())
          s.mode = "delay"
          t.writable()
          h.assert_true(next is t.link.write_timer.current)
          h.assert_true(s.attempts(1)? is s.attempts(2)?)
        end
        h.assert_true(t.readable())
        t.sent_id(2)
      end
      h.assert_true(t.readable())
      h.assert_false(t.link.write_timer.active())
      s.feed(_Join(_TestTurns.chunks()?))?
      let data = t.take() as _PairIncoming[_ListenerMessage]
      h.assert_true(data.message is _CoordData)
    else
      h.fail("queued " + mode)
      error
    then t.fail("done")
    end

  fun _invalid(h: pt.TestHelper) ? =>
    let s = _TestTurns.listener(h)
    let t = s.turns()?
    try
      t.begin_local()
      s.beat = _CoordBusy(0, 1)
      s.tick()?
      s.failure("peer / invalid heartbeat")?
      h.assert_eq[USize](0, s.attempts.size())
      h.assert_eq[USize](1, s.aborts)
    else error
    then t.fail("done")
    end

  fun _disconnect(h: pt.TestHelper) ? =>
    let s = _TestTurns.listener(h)
    let t = s.turns()?
    try
      s.mode = "refuse"
      t.begin_local()
      t.control(_CoordCredit(7, 3))
      s.mode = "disconnect"
      t.writable()
      s.failure("peer / write failed")?
      h.assert_eq[USize](1, s.aborts)
      h.assert_eq[USize](2, s.attempts.size())
    else error
    then t.fail("done")
    end
