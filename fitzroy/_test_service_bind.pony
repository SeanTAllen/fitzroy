use pt = "pony_test"

class \nodoc\ iso _TestServiceBind is pt.UnitTest
  fun name(): String => "ledger/service/bind"

  fun apply(h: pt.TestHelper) ? =>
    for op in ["cancel"; "fire"; "timer"].values() do
      for success in [false; true].values() do
        _late(h, op, success)?
      end
    end
    for op in ["reject"; "ip"; "port"; "close"; "cancel"].values() do
      _bind(h, op)?
    end

  fun _late(h: pt.TestHelper, op: String, success: Bool) ? =>
    let f = _ServiceFixture.fresh(h)?
    try
      f.open()?
      f.denied()
      let alarm = f.alarms(0)?
      match op
      | "cancel" => f.cancel_service()
      else f.timeout(alarm, op == "fire")
      end
      _WriterFixture.reopen(f.dir)?
      f.cancel_service()
      f.timeout(alarm, true)
      f.denied()
      h.assert_eq[USize](0, f.closes + f.results.size())
      if success then f.state.bound(f, true, 9012)
      else f.state.failed(f)
      end
      f.state.failed(f)
      f.state.closed(f)
      f.cancel_service()
      f.failed(_ServiceFixture.reason(op))?
      h.assert_eq[USize](if success then 1 else 0 end, f.closes)
      h.assert_eq[USize](0, f.announced + f.launches)
    else error
    then f.cleanup()
    end

  fun _bind(h: pt.TestHelper, op: String) ? =>
    let f = _ServiceFixture.fresh(h)?
    try
      f.open()?
      match op
      | "reject" =>
        f.state.failed(f)
        f.failed("receiver / listen failed")?
      | "ip" | "port" =>
        f.state.bound(f, op != "ip", if op == "port" then 0 else 9012 end)
        f.failed("receiver / invalid listener address")?
      else
        f.state.bound(f, true, 9012)
        f.state.bound(f, true, 9012)
        f.timeout(f.alarms(0)?, true)
        f.timeout(f.alarms(0)?, false)
        h.assert_eq[USize](0, f.closes + f.results.size())
        if op == "close" then
          f.state.closed(f)
          f.failed("receiver / listener closed")?
        else
          f.cancel_service()
          f.failed("receiver / cancelled")?
        end
      end
      let listen = (op == "close") or (op == "cancel")
      let close = (op != "reject") and (op != "close")
      h.assert_eq[USize](if listen then 1 else 0 end, f.announced)
      h.assert_eq[USize](if close then 1 else 0 end, f.closes)
      f.denied()
    else error
    then f.cleanup()
    end
