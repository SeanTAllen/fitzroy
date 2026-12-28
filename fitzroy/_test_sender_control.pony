use pt = "pony_test"
use time = "time"

class \nodoc\ iso _TestSenderControl is pt.UnitTest
  fun name(): String => "replay/paired/listener"

  fun apply(h: pt.TestHelper) ? =>
    for stage in [as USize: 0; 1; 2; 3].values() do
      for late in ["ready"; "timer"; "settle"].values() do
        _cancel(h, stage, late)?
      end
      if stage < 3 then
        _timeout(h, stage, true)?
        _timeout(h, stage, false)?
      end
    end
    _errors(h)?
    _success(h)?

  fun _cancel(h: pt.TestHelper, stage: USize, late: String) ? =>
    let f = _SenderFixture(h)
    f.advance(stage)?
    let c = f.control
    c.settled(f, f, "input / cancelled")
    if stage == 0 then c.bound(f) end
    h.assert_eq[USize](1, f.closes)
    h.assert_eq[USize](if stage == 0 then 0 else 1 end, f.announced)
    f.rejected()?
    match late
    | "ready" => c.ready(f, f)
    | "timer" => c.expired(f, f.timer, true)
    | "settle" => c.settled(f, f, _InputTurn(1))
    end
    c.expired(f, f.timer, false)
    c.ready(f, f)
    c.settled(f, f, "late")
    h.assert_eq[USize](if stage == 3 then 1 else 0 end, f.reads)
    h.assert_eq[USize](if stage >= 2 then 1 else 0 end, f.attached)
    h.assert_eq[USize](0, f.stops.size())
    h.assert_eq[USize](1, f.results.size())
    h.assert_eq[String]("input / cancelled", f.results(0)? as String)

  fun _timeout(h: pt.TestHelper, stage: USize, fired: Bool) ? =>
    let f = _SenderFixture(h)
    f.advance(stage)?
    f.control.expired(f, f.timer, fired)
    if stage == 0 then f.control.bound(f) end
    let reason =
      if fired then "setup / deadline exceeded" else "setup / timer failed" end
    f.failure(reason)?
    h.assert_eq[USize](1, f.closes)

  fun _errors(h: pt.TestHelper) ? =>
    let bind = _SenderFixture(h)
    bind.control.fail(bind, "setup / listen failed")
    bind.failure("setup / listen failed")?

    let addr = _SenderFixture(h)
    addr.bad_address = true
    addr.control.bound(addr)
    h.assert_eq[USize](1, addr.closes)
    addr.failure("setup / cannot read listener address")?

    let early = _SenderFixture(h)
    early.control.bound(early)
    early.control.closed(early)
    early.failure("setup / listener closed")?

  fun _success(h: pt.TestHelper) ? =>
    let f = _SenderFixture(h)
    f.advance(2)?
    f.rejected()?
    let c = f.control
    let last = _InputTurn(8)
    c.ready(f, h)
    c.settled(f, h, "foreign")
    h.assert_eq[USize](0, f.reads)
    h.assert_eq[USize](0, f.results.size())
    c.ready(f, f)
    c.ready(f, f)
    c.expired(f, f.timer, true)
    c.settled(f, f, last)
    c.settled(f, f, "late")
    h.assert_eq[USize](1, f.reads)
    h.assert_eq[USize](1, f.attached)
    h.assert_eq[USize](1, f.closes)
    h.assert_eq[USize](1, f.announced)
    h.assert_eq[USize](0, f.stops.size())
    h.assert_eq[USize](1, f.results.size())
    h.assert_true(last is f.results(0)?)

class \nodoc\ _SenderFixture is _SenderHost
  let _h: pt.TestHelper
  embed _setup: _Startup = _Startup(_WatchStub)
  let timer: time.Timer tag
  embed control: _SenderControl
  var bad_address: Bool = false
  var announced: USize = 0
  var attached: USize = 0
  var closes: USize = 0
  var reads: USize = 0
  embed stops: Array[String] = Array[String]
  embed results: Array[(_InputTurn | String)] = Array[(_InputTurn | String)]

  new create(h: pt.TestHelper) =>
    _h = h
    timer = _setup.start()
    h.dispose_when_done(_setup.timers())
    control = _SenderControl(this)

  fun ref advance(stage: USize) ? =>
    control.ready(this, this)
    if stage >= 1 then control.bound(this) end
    control.ready(this, this)
    if stage >= 2 then control.accept(this, 42)? end
    _h.assert_eq[USize](0, reads)
    if stage >= 3 then control.ready(this, this) end

  fun ref rejected() ? =>
    try control.accept(this, 44)? else return end
    error

  fun ref failure(reason: String) ? =>
    rejected()?
    control.fail(this, "late")
    control.ready(this, this)
    _h.assert_eq[USize](1, stops.size())
    _h.assert_eq[String](reason, stops(0)?)
    _h.assert_eq[USize](0, results.size())
    control.settled(this, this, "late source failure")
    _h.assert_eq[USize](1, results.size())
    _h.assert_eq[String](reason, results(0)? as String)
    _h.assert_eq[USize](0, reads)

  fun ref setup(): _Startup => _setup

  fun ref announce() ? =>
    if bad_address then error end
    announced = announced + 1

  fun ref attach(fd: U32) =>
    _h.assert_eq[U32](42, fd)
    attached = attached + 1

  fun ref close_listener() =>
    closes = closes + 1
    control.closed(this)

  fun ref stop(reason: String) =>
    _h.assert_true(_setup.expired(timer, true) is None)
    stops.push(reason)

  fun ref begin_input() =>
    _h.assert_true(_setup.expired(timer, true) is None)
    reads = reads + 1

  fun ref report(result: (_InputTurn | String)) =>
    _h.assert_true(_setup.expired(timer, true) is None)
    results.push(result)
