use time = "time"
use pt = "pony_test"

class \nodoc\ iso _TestDestinationStop is pt.UnitTest
  fun name(): String => "committed/coord/destination/stop"

  fun apply(h: pt.TestHelper) ? =>
    for receiver_first in [true; false].values() do
      let f = _TestDestination(h)?
      try _early(f, receiver_first)?
      else error
      then f.dispose()
      end
    end
    _abort(h)?
    _stale(h)?

  fun _early(f: _TestDestination, receiver_first: Bool) ? =>
    let h = f.h
    let s = f.s
    f.negotiate()?
    f.activate()?
    let turn = f.ready()?
    s.mode = "delay"
    s.close_now = false
    f.owner.output(h, turn)
    s.reply()? as _PairReconciled
    f.feed(_CoordReject("peer stopped"))?
    h.assert_eq[USize](1, s.target.cancelled)
    h.assert_eq[USize](0, s.closes)
    f.held()
    f.owner.output(h, turn)
    f.owner.settled(s.target, _OutputCancelled)
    h.assert_eq[USize](0, s.target.commands.size())
    h.assert_eq[USize](0, s.sent.size())
    f.held()
    f.owner.sent_id(s.id)
    h.assert_eq[USize](1, s.closes)
    if receiver_first then
      f.owner.settled(h, "receiver lost")
      f.held()
      f.owner.closed()
    else
      f.owner.closed()
      f.held()
      f.owner.settled(h, _OutputCancelled)
    end
    f.owner.closed()
    f.owner.settled(h, "late")
    h.assert_eq[USize](1, s.target.cancelled)
    h.assert_eq[String]("peer stopped", f.result()? as String)

  fun _abort(h: pt.TestHelper) ? =>
    let f = _TestDestination(h where fault = "close")?
    try
      f.connect()?
      f.input("/xy z")?
      f.prepare()?
      let task = f.s.task as _ListenerTask
      f.s.tick(8, f.sequence)?
      f.owner.fail("peer lost")
      h.assert_true(f.io.hit)
      h.assert_eq[USize](1, f.s.target.cancelled)
      f.owner.advance(task)
      f.owner.fail("late")
      h.assert_eq[USize](0, f.s.sent.size())
      f.held()
      f.owner.settled(h, _OutputCancelled)
      h.assert_eq[String](
        "peer lost / checkpoint / storage / close pending failed",
        f.result()? as String)
    else error
    then f.dispose()
    end

  fun _stale(h: pt.TestHelper) ? =>
    let f = _TestDestination(h)?
    try
      f.negotiate()?
      let task = f.s.task as _ListenerTask
      f.s.tick(8, 0)?
      f.owner.closed()
      f.owner.advance(task)
      h.assert_true(f.s.decision is None)
      h.assert_eq[String]("peer / connection lost", f.result()? as String)
    else error
    then f.dispose()
    end

class \nodoc\ iso _TestDestinationGates is pt.UnitTest
  fun name(): String => "committed/coord/destination/gates"

  fun apply(h: pt.TestHelper) ? =>
    for mode in ["auth"; "confirm"; "ready"; "settled"].values() do
      let old = _TestReconciliationFixture(h, "discard")?
      let f = _TestDestination(h where old = old)?
      try
        _startup(f, mode)?
        old.files(false, false)?
      else
        h.fail("startup " + mode)
        error
      then f.dispose()
      end
    end
    let modes = ["settled"; "count"; "early"; "eof"; "inline"; "late"]
    for mode in modes.values() do
      let f = _TestDestination(h)?
      try _drain(f, mode)?
      else
        h.fail("drain " + mode)
        error
      then f.dispose()
      end
    end

  fun _startup(f: _TestDestination, mode: String) ? =>
    let s = f.s
    let h = f.h
    s.close_now = false
    if mode == "confirm" then
      f.owner.start()
      s.reply()? as _PairSummary
      f.feed(_CoordConfirm(8, 0, 0))?
      h.assert_eq[USize](1, s.aborts)
      h.assert_eq[USize](0, s.sent.size())
      h.assert_eq[String](
        "peer / unexpected listener message", f.result()? as String)
      return
    end
    f.negotiate(false, mode == "auth")?
    match mode
    | "auth" =>
      h.assert_true(s.task is None)
      h.assert_true(s.decision is None)
    | "ready" =>
      f.activate()?
      let ready = f.ready()?.event as _OutputReady
      let wrong = _OutputTurn(_OutputReady(ready.state, ready.quota))
      f.owner.output(h, wrong)
      h.assert_eq[USize](1, s.target.cancelled)
      f.owner.settled(h, _OutputCancelled)
    | "settled" =>
      f.activate()?
      f.owner.settled(h, "receiver lost")
      h.assert_eq[USize](0, s.target.cancelled)
    end
    f.held()
    let reject = s.reply()? as _CoordReject
    if mode == "settled" then
      h.assert_eq[String]("receiver lost", reject.reason)
    end
    h.assert_eq[USize](1, s.closes)
    f.owner.closed()
    h.assert_eq[String](reject.reason, f.result()? as String)

  fun _drain(f: _TestDestination, mode: String) ? =>
    let h = f.h
    let s = f.s
    f.connect()?
    f.finish()?
    if mode == "settled" then
      f.owner.settled(h, "receiver lost")
      s.reply()? as _CoordReject
      h.assert_eq[USize](0, s.sent.size())
      h.assert_eq[USize](0, s.target.cancelled)
      h.assert_eq[String]("receiver lost", f.result()? as String)
      return
    end
    if mode == "early" then s.mode = "delay" end
    f.owner.settled(h, _OutputFinished)
    s.reply()? as _CoordDrained
    if mode == "late" then s.close_now = false end
    if mode != "eof" then
      f.feed(_CoordConfirm(8, 0, if mode == "count" then 1 else 0 end))?
    end
    if mode == "late" then
      f.held()
      f.owner.expired(f.owner.turns.link.wait.current as time.Timer tag, true)
    end
    f.owner.closed()
    f.owner.sent_id(s.id)
    let result = f.result()?
    match mode
    | "inline" => h.assert_eq[U64](0, result as U64)
    | "late" =>
      h.assert_eq[String]("peer / close deadline exceeded", result as String)
      h.assert_eq[USize](1, s.closes)
      h.assert_eq[USize](1, s.aborts)
    | "count" =>
      h.assert_eq[String](
        "peer / unexpected listener confirm", result as String)
      h.assert_eq[USize](1, s.aborts)
      h.assert_eq[USize](0, s.sent.size())
    else h.assert_eq[String]("peer / connection lost", result as String)
    end
