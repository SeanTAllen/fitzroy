use pt = "pony_test"

class \nodoc\ iso _TestOriginStop is pt.UnitTest
  fun name(): String => "committed/coord/origin/stop"

  fun apply(h: pt.TestHelper) ? =>
    for first in [true; false].values() do
      let f = _TestOrigin(h)?
      try _reject(f, first)?
      else error
      then f.dispose()
      end
    end
    for mode in ["open"; "publish"; "settled"; "commit"].values() do
      let fault = if mode == "publish" then "close" else "" end
      let f = _TestOrigin(h where fault = fault)?
      try _abort(f, mode)?
      else error
      then f.dispose()
      end
    end

  fun _reject(f: _TestOrigin, first: Bool) ? =>
    let h = f.h
    let s = f.s
    f.connect()?
    h.assert_true(f.owner.input_active(h))
    h.assert_false(f.owner.input_active(s))
    f.input("/x")?
    let prior = s.current()?
    s.mode = "delay"
    s.close_now = false
    f.owner.checkpoint(h, prior)
    f.request()? as _CoordPrepare
    f.inject(_CoordReject("peer stopped"))?
    h.assert_false(f.owner.input_active(h))
    h.assert_false(f.owner.input_active(s))
    h.assert_eq[USize](1, s.cancelled)
    h.assert_eq[USize](0, s.closes)
    f.held()
    f.owner.record(h, prior, "/x".array())
    f.owner.settled(s, "stale")
    f.owner.sent_id(s.id)
    h.assert_eq[USize](1, s.closes)
    if first then
      f.owner.settled(h, "cancelled")
      f.held()
      f.owner.closed()
    else
      f.owner.closed()
      f.held()
      f.owner.settled(h, "cancelled")
    end
    f.owner.closed()
    f.owner.settled(h, "late")
    h.assert_false(f.owner.input_active(h))
    h.assert_false(f.owner.input_active(s))
    h.assert_eq[USize](1, s.cancelled)
    h.assert_eq[USize](0, s.sent.size())
    h.assert_eq[String]("peer stopped", f.result()?.failure as String)

  fun _abort(f: _TestOrigin, mode: String) ? =>
    let h = f.h
    let s = f.s
    f.connect()?
    if mode != "open" then
      f.input("/xy z")?
      f.prepare()?
    end
    let task = s.task
    match mode
    | "commit" =>
      f.publish(true)?
      f.receive()?
      f.owner.settled(h, "input lost")
      f.owner.sent_id(s.id)
      h.assert_eq[USize](0, s.cancelled)
      h.assert_eq[String]("input lost", f.result()?.failure as String)
    | "settled" =>
      s.close_now = false
      f.owner.settled(h, "input lost")
      f.request()? as _CoordReject
      f.owner.advance(task as _ConnectorTask)
      f.held()
      f.owner.closed()
      h.assert_eq[USize](0, s.cancelled)
      h.assert_eq[String]("input lost", f.result()?.failure as String)
    else
      f.owner.fail("peer lost")
      h.assert_eq[USize](1, s.cancelled)
      f.held()
      f.owner.record(h, s.current()?, "/x".array())
      f.owner.fail("late")
      f.owner.settled(h, "cancelled")
      let reason =
        if mode == "publish" then
          f.owner.advance(task as _ConnectorTask)
          h.assert_true(f.roots.io.hit)
          "peer lost / checkpoint / storage / close pending failed"
        else "peer lost"
        end
      h.assert_eq[String](reason, f.result()?.failure as String)
    end
    h.assert_eq[USize](0, s.sent.size())
    h.assert_eq[USize](0, s.commits)

class \nodoc\ iso _TestOriginEvidence is pt.UnitTest
  fun name(): String => "committed/coord/origin/evidence"

  fun apply(h: pt.TestHelper) ? =>
    for mode in ["credit"; "committed"; "busy"; "drain"].values() do
      let f = _TestOrigin(h)?
      try _check(f, mode)?
      else error
      then f.dispose()
      end
    end

  fun _check(f: _TestOrigin, mode: String) ? =>
    let h = f.h
    let s = f.s
    f.connect()?
    match mode
    | "credit" | "busy" =>
      f.owner.record(h, s.current()?, "/x".array())
      f.request()? as _CoordData
      if mode == "busy" then f.inject(_CoordBusy(8, 1))?
      else f.inject(_CoordCredit(8, 2))?
      end
      h.assert_eq[USize](0, s.completions)
    | "committed" =>
      f.input("/x")?
      f.prepare()?
      f.publish()?
      f.inject(_CoordCommitted(8, 2))?
    | "drain" =>
      f.finish()?
      f.inject(_CoordDrained(8, 0, 1))?
      f.request()? as _CoordReject
      h.assert_eq[USize](0, s.cancelled)
      h.assert_true(f.result()?.failure isnt None)
      return
    end
    h.assert_eq[USize](0, s.commits)
    h.assert_eq[USize](1, s.cancelled)
    f.held()
    f.owner.settled(h, "cancelled")
    h.assert_true(f.result()?.failure isnt None)
