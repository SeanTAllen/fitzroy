use pt = "pony_test"

class \nodoc\ iso _TestServiceChild is pt.UnitTest
  fun name(): String => "ledger/service/child"

  fun apply(h: pt.TestHelper) ? =>
    for op in ["cancel"; "active"; "timer"; "fire"].values() do
      for reply in ["cancel"; "reject"; "loss"; "confirmed"].values() do
        _run(h, op, reply)?
      end
    end
    for reply in ["start"; "confirmed"; "active"].values() do
      _run(h, "normal", reply)?
    end

  fun _run(h: pt.TestHelper, op: String, reply: String) ? =>
    let f = _ServiceFixture.fresh(h)?
    try
      let t = _attach(f)?
      let timer = f.alarms(1)?
      let active = (op == "active") or (reply == "active")
      if active then
        t.started()
        f.state.started(f)
        f.timeout(timer, false)
        f.timeout(timer, true)
        h.assert_eq[USize](0, f.cancels + f.results.size())
      end
      if op == "normal" then
        _normal(f, t, reply)?
      else
        if (op == "fire") or (op == "timer") then
          f.timeout(timer, op == "fire")
        else f.cancel_service()
        end
        f.state.started(f)
        f.timeout(timer, true)
        f.cancel_service()
        h.assert_eq[USize](1, f.cancels)
        h.assert_eq[USize](0, f.results.size())
        h.assert_eq[USize](1, f.port.aborts)
        let cancel = f.port.results(0)? as String
        h.assert_eq[String]("receiver / cancelled", cancel)
        _stopped(f, op, reply)?
      end
      _retired(f)?
    else error
    then f.cleanup()
    end

  fun _attach(f: _TestServiceFixture): _ReceiverTransport ? =>
    let h = f.h
    f.denied()
    f.open()?
    f.state.bound(f, true, 9012)
    let child = f.state.accept(f, 23)?
    h.assert_true(child is f.child)
    f.denied()
    h.assert_eq[USize](1, f.closes)
    h.assert_eq[USize](1, f.launches)
    h.assert_eq[USize](1, f.announced)
    h.assert_eq[USize](2, f.alarms.size())
    h.assert_true(f.alarms(0)? isnt f.alarms(1)?)
    f.timeout(f.alarms(0)?, true)
    f.timeout(f.alarms(0)?, false)
    h.assert_eq[USize](0, f.cancels + f.results.size())
    h.assert_true(_WriterFixture.held(f.dir))
    f.transport as _ReceiverTransport

  fun _normal(f: _TestServiceFixture, t: _ReceiverTransport, reply: String) ? =>
    if reply == "start" then
      t.fail("receiver / accept failed")
      f.state.finished(f, f.port.results(0)?)
      f.failed("receiver / accept failed")?
    else
      t.dispose()
      f.state.finished(f, _ReceiverConfirmed)
      if reply == "active" then
        f.h.assert_true(f.results(0)? is _ReceiverConfirmed)
      else f.failed("receiver / confirmation before startup")?
      end
    end
    f.h.assert_eq[USize](0, f.cancels)

  fun _stopped(f: _TestServiceFixture, op: String, reply: String) ? =>
    let why = _ServiceFixture.reason(op)
    match reply
    | "reject" =>
      let err = _ReceiverFailure(_LedgerConflict, "conflict", None)
      f.state.finished(f, err)
      f.h.assert_true(f.results(0)? is err)
    | "confirmed" =>
      f.state.finished(f, _ReceiverConfirmed)
      f.failed(why)?
    | "loss" =>
      f.state.finished(f, "lost")
      if (op == "timer") or (op == "fire") then f.failed(why)?
      else f.failed("lost")?
      end
    else
      f.state.finished(f, f.port.results(0)?)
      f.failed(why)?
    end

  fun _retired(f: _TestServiceFixture) ? =>
    let owner = _Resolution.open(f.dir)?
    try
      let n = f.cancels
      f.state.started(f)
      f.state.closed(f)
      f.state.finished(f, _ReceiverConfirmed)
      f.state.failed(f)
      f.cancel_service()
      f.denied()
      f.timeout(f.alarms(1)?, true)
      f.h.assert_eq[USize](n, f.cancels)
      f.h.assert_eq[USize](1, f.results.size())
      f.h.assert_eq[USize](1, f.launches)
      f.h.assert_true(_WriterFixture.held(f.dir))
    else error
    then owner.dispose()
    end
