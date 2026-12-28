use time = "time"
use pt = "pony_test"

class \nodoc\ iso _TestTurnClose is pt.UnitTest
  fun name(): String => "committed/coord/turns/close"

  fun apply(h: pt.TestHelper) ? =>
    for immediate in [true; false].values() do
      for mode in ["inline"; "delay"; "queued"; "refuse"].values() do
        _out(h, mode, immediate, false)?
        _out(h, mode, immediate, true)?
      end
      _in(h, immediate, false)?
      _in(h, immediate, true)?
      _early(h, immediate, "confirm")?
      _early(h, immediate, "reject")?
    end
    for mode in ["write"; "close"; "unread"].values() do
      _early(h, false, mode)?
    end
    for mode in ["lost"; "premature"; "early"; "unfinished"].values() do
      _loss(h, mode)?
    end
    for mode in
      [ "duplicate"
        "offer"
        "queue"
        "unread"
        "chunks"
        "before"
        "invalid"
        "terminal"
        "busy"
        "empty"
        "reject"
        "confirm"
        "finish" ].values()
    do
      _gate(h, mode)?
    end

  fun _out(h: pt.TestHelper, mode: String, immediate: Bool, reject: Bool) ? =>
    let s = _TestTurns.connector(h)
    let t = s.turns()?
    try
      s.immediate = immediate
      t.begin_local()
      s.mode = if mode == "queued" then "delay" else mode end
      if (mode == "queued") or (mode == "refuse") then s.tick()? end
      if reject then t.reject("one\ntwo")
      else t.terminal(_CoordConfirm(7, 3, 5))
      end
      if mode != "inline" then
        h.assert_true(t.take() is None)
        h.assert_eq[USize](0, s.closes)
        s.mode = "inline"
        if mode == "refuse" then t.writable() else t.sent_id(1) end
      end
      h.assert_eq[USize](1, s.closes)
      let parts = s.attempts(s.attempts.size() - 1)?
      if reject then
        let reason = _PairConnectorCodec.encode(_CoordReject("one two"))?
        h.assert_array_eq[U8](_Join(reason), _Join(parts))
      else
        let confirm = _PairConnectorCodec.encode(_CoordConfirm(7, 3, 5))?
        h.assert_array_eq[U8](_Join(confirm), _Join(parts))
      end
      if not immediate then
        h.assert_true(t.take() is None)
        t.closed()
      end
      if reject then s.failure("one\ntwo")?
      else
        h.assert_true(t.take() is _PairClosed)
        s.late()?
      end
      h.assert_eq[USize](0, s.aborts)
    else
      h.fail("outgoing " + mode)
      error
    then t.fail("done")
    end

  fun _in(h: pt.TestHelper, immediate: Bool, reject: Bool) ? =>
    let s = _TestTurns.listener(h)
    let t = s.turns()?
    try
      s.immediate = immediate
      t.await_peer()
      if reject then
        s.feed(_Join(_PairConnectorCodec.encode(_CoordReject("stop"))?))?
      else
        s.feed(_Join(_PairConnectorCodec.encode(_CoordConfirm(7, 3, 5))?))?
        let event = t.take() as _PairIncoming[_ListenerMessage]
        h.assert_eq[U64](5, (event.message as _CoordConfirm).count)
        h.assert_eq[USize](0, s.closes)
        t.finish()
      end
      h.assert_eq[USize](1, s.closes)
      if not immediate then
        h.assert_true(t.take() is None)
        t.closed()
      end
      if reject then s.failure("stop")?
      else
        h.assert_true(t.take() is _PairClosed)
        s.late()?
      end
    else error
    then t.fail("done")
    end

  fun _loss(h: pt.TestHelper, mode: String) ? =>
    let s = _TestTurns.listener(h)
    let t = s.turns()?
    try
      s.mode = if mode == "lost" then "lost" else "delay" end
      t.begin_local()
      t.control(_CoordDrained(7, 3, 5))
      if mode == "unfinished" then t.sent_id(1) end
      if (mode == "early") or (mode == "unfinished") then
        s.feed(_Join(_PairConnectorCodec.encode(_CoordConfirm(7, 3, 5))?))?
      end
      t.closed()
      s.failure("peer / connection lost")?
      h.assert_eq[USize](0, s.closes)
    else error
    then t.fail("done")
    end

  fun _gate(h: pt.TestHelper, mode: String) ? =>
    let s = _TestTurns.connector(h)
    let t = s.turns()?
    try
      if mode != "before" then t.begin_local() end
      let msg = _CoordCommit(7, 2)
      match mode
      | "duplicate" => t.await_peer()
      | "offer" | "queue" | "unread" =>
        if mode == "queue" then
          s.mode = "delay"
          s.tick()?
        end
        t.offer(_TestTurns.chunks()?)
        if mode == "unread" then s.feed(_TestTurns.credit()?)? end
        t.control(msg)
      | "chunks" =>
        t.offer([])
        s.failure("peer / unexpected write")?
        h.assert_eq[USize](0, s.attempts.size())
        h.assert_eq[USize](1, s.aborts)
        return
      | "before" => t.control(msg)
      | "invalid" => t.control(_CoordCommit(0, 1))
      | "terminal" => t.terminal(msg)
      | "busy" => t.control(_CoordBusy(7, 0))
      | "empty" => t.reject("")
      | "reject" => t.control(_CoordReject("stop"))
      | "confirm" => t.control(_CoordConfirm(7, 3, 5))
      | "finish" => t.finish()
      end
      t.take() as String
      h.assert_eq[USize](1, s.aborts)
      s.late()?
    else
      h.fail("gate " + mode)
      error
    then t.fail("done")
    end

  fun _early(h: pt.TestHelper, immediate: Bool, mode: String) ? =>
    let s = _TestTurns.listener(h)
    let t = s.turns()?
    try
      s.mode = "delay"
      s.immediate = immediate
      t.begin_local()
      let confirm = (mode == "confirm") or (mode == "unread")
      if confirm then t.control(_CoordDrained(7, 3, 5))
      else
        let cid = _TestWireInput.bytes(16)
        t.control(_PairSummary("w", cid, 0, false, None, None))
      end
      let reply: _ToListener =
        if confirm then _CoordConfirm(7, 3, 5) else _CoordReject("stop") end
      s.feed(_Join(_PairConnectorCodec.encode(reply)?))?
      t.sent_id(2)
      h.assert_eq[USize](0, s.closes)
      h.assert_true(t.take() is None)
      if mode == "write" then
        t.expired(t.link.write_timer.current as time.Timer tag, true)
        s.failure("stop")?
        h.assert_eq[USize](1, s.aborts)
        return
      end
      t.sent_id(1)
      if mode == "unread" then
        t.finish()
        s.failure("peer / unexpected finish")?
        return
      end
      if confirm then
        h.assert_eq[USize](0, s.closes)
        let event = t.take() as _PairIncoming[_ListenerMessage]
        event.message as _CoordConfirm
        t.finish()
      end
      h.assert_eq[USize](1, s.closes)
      if not immediate then
        h.assert_true(t.take() is None)
        if mode == "close" then s.tick()? else t.closed() end
      end
      if confirm then
        h.assert_true(t.take() is _PairClosed)
        s.late()?
      else s.failure("stop")?
      end
    else
      h.fail("early terminal " + mode)
      error
    then t.fail("done")
    end
