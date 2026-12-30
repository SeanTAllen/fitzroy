use net = "net"
use pt = "pony_test"
use time = "time"

class \nodoc\ iso _TestPairStartup is pt.UnitTest
  fun name(): String => "pair/tcp/startup"

  fun apply(h: pt.TestHelper) ? =>
    let roots = _TestPairRoots(h, 3)?
    _check(h, roots.c, roots.l)?
    _check(h, roots.l, roots.c)?
    for mode in
      ["bind"; "late"; "cancel"; "wait"; "close"; "port"; "child"; "active"]
        .values()
    do
      _listen(h, roots.l, mode)?
    end
    _output(h)?
    _inventory(h)?
    _before_start(h)?
    h.assert_eq[String]("cleanup", _PairOutcome(7, None, "cleanup") as String)
    h.assert_eq[String](
      "peer / missing confirmation", _PairOutcome(None, None, None) as String)
    h.assert_eq[String](
      "cancelled", _PairOutcome(0, "cancelled", "cancelled") as String)
    let lost = _PairOutcome(None, "peer / cancelled", "peer / connection lost")
    h.assert_eq[String](
      "peer / cancelled / peer / connection lost", lost as String)

  fun _inventory(h: pt.TestHelper) ? =>
    let history = _TestReconciliationFixture(h, "replace")?
    let pending = _TestBoot(h, history.l)
    pending.step()
    h.assert_true(history.l.open() is _StoreLocked)
    pending.stop()
    pending.step()
    pending.check("cancelled")?
    history.l.released(h)?
    for disk in [history.l; history.c].values() do
      let broken = _TestPairDisk(h, disk.spec where current = "FZ".array())?
      let bad = _TestBoot(h, broken)
      bad.step()
      bad.check(_PairBytes.invalid())?
      broken.released(h)?
    end

  fun _before_start(h: pt.TestHelper) ? =>
    let roots = _TestPairRoots(h, 3)?
    let left = _TestConnectorHost(h)
    let right = _TestListenerHost(h)
    let c =
      _PairConnectorOwner(
        left, _WatchStub, roots.c.run()? as _VerifiedPairStore)
    let l =
      _PairListenerOwner(
        right, _WatchStub, roots.l.run()? as _VerifiedPairStore)
    left.owner = c
    right.owner = l
    left.mode = "silent-abort"
    right.mode = "silent-abort"
    c.fail("peer / cancelled")
    l.fail("peer / cancelled")
    h.assert_eq[USize](1, left.aborts)
    h.assert_eq[USize](1, right.aborts)
    h.assert_eq[USize](1, left.results.size())
    h.assert_eq[USize](1, right.results.size())
    roots.c.released(h)?
    roots.l.released(h)?
    for worker in [as (_PairListenerOwner | _PairConnectorOwner): c; l].values()
    do
      worker.start()
      worker.closed()
      worker.fail("late")
    end
    h.assert_eq[USize](0, left.sent.size())
    h.assert_eq[USize](0, right.sent.size())
    for results in [left.results; right.results].values() do
      h.assert_eq[USize](1, results.size())
      h.assert_eq[String]("peer / cancelled", results(0)? as String)
    end
    roots.c.released(h)?
    roots.l.released(h)?

  fun _check(h: pt.TestHelper, disk: _TestPairDisk, other: _TestPairDisk) ? =>
    let role = disk.spec.role
    let first = _TestBoot(h, disk)
    let busy = _TestBoot(h, disk)
    busy.check("checkpoint / storage / locked")?
    let wrong = _TestBoot(h, disk where role = other.spec.role)
    wrong.check("checkpoint / storage / wrong worker role")?
    first.stop()
    first.step()
    first.check("cancelled")?
    disk.released(h)?
    let stale = _TestBoot(h, disk where cluster = _ReceiverFixture.other())
    stale.check("checkpoint / storage / cluster ID mismatch")?
    if role is _CoordConnectorRole then
      let zero = _TestBoot(h, disk where port = 0)
      zero.check("peer / port must be nonzero")?
      for started in [true; false].values() do
        let dial = _TestBoot(h, disk)
        dial.step()
        h.assert_eq[USize](1, dial.transfers)
        dial.finish(started)?
        disk.released(h)?
      end
    end

  fun _listen(h: pt.TestHelper, disk: _TestPairDisk, mode: String) ? =>
    let f = _TestBoot(h, disk)
    let s = f.state
    f.step()
    h.assert_eq[USize](1, f.binds)
    f.reject()?
    let bind = f.alarms(0)?
    match mode
    | "bind" =>
      s.failed(f)
      f.check("peer / listen failed")?
    | "late" =>
      s.expired(f, bind, true)
      h.assert_eq[USize](0, f.results.size())
      s.bound(f, true, 33)
      h.assert_eq[USize](1, f.closes)
      f.check("setup / deadline exceeded")?
    | "cancel" =>
      f.stop()
      h.assert_eq[USize](0, f.results.size())
      s.failed(f)
      f.result("cancelled")?
    | "port" =>
      s.bound(f, true, 0)
      h.assert_eq[USize](1, f.closes)
      f.check("peer / invalid listener address")?
    else
      s.bound(f, true, 33)
      h.assert_eq[USize](1, f.announced)
      s.expired(f, bind, true)
      h.assert_eq[USize](0, f.results.size())
      match mode
      | "wait" =>
        f.stop()
        h.assert_eq[USize](1, f.closes)
        f.result("cancelled")?
      | "close" =>
        s.closed(f)
        f.result("peer / listener closed")?
      else
        h.assert_true(s.accept(f, 12)? is f.child)
        h.assert_eq[USize](1, f.closes)
        f.reject()?
        h.assert_eq[USize](1, f.transfers)
        f.finish(mode == "active")?
      end
    end
    f.reject()?
    disk.released(h)?

  fun _output(h: pt.TestHelper) ? =>
    let f = _TestDestination(h)?
    try
      f.negotiate()?
      f.s.mode = "open-error"
      f.s.run()?
      f.held()
      f.s.reply()? as _CoordReject
      f.owner.sent_id(f.s.id)
      h.assert_eq[String]("output / invalid session", f.result()? as String)
    else error
    then f.dispose()
    end

class \nodoc\ _TestBoot is _PairLaunchHost
  let _h: pt.TestHelper
  let _disk: _TestPairDisk
  embed state: _PairStartup
  embed _setup: _Startup = _Startup(_WatchStub)
  embed alarms: Array[time.Timer tag] = Array[time.Timer tag]
  embed results: Array[_PairResult] = Array[_PairResult]
  let child: _TestAccepted = _TestAccepted
  var _store: (_VerifiedPairStore | None) = None
  var _queued: Bool = false
  var binds: USize = 0
  var transfers: USize = 0
  var cancels: USize = 0
  var closes: USize = 0
  var announced: USize = 0

  new create(
    h: pt.TestHelper,
    disk: _TestPairDisk,
    role: (_CoordRole | None) = None,
    cluster: _Bytes = _TestWorkerFixture.id(),
    port: U16 = 22)
  =>
    _h = h
    _disk = disk
    let r =
      match role
      | let expected: _CoordRole => expected
      else disk.spec.role
      end
    state = _PairStartup(r)
    h.dispose_when_done(_setup.timers())
    state.open(this, disk.dir, disk.spec, cluster, port)

  fun ref setup(): _Startup => _setup
  fun ref arm() => alarms.push(_setup.start())
  fun ref schedule() => _queued = true
  fun ref bind() => binds = binds + 1
  fun ref stop() => state.stop(this, "cancelled")

  fun ref step() =>
    _h.assert_true(_queued)
    _queued = false
    state.advance(this)

  fun ref close_listener() =>
    closes = closes + 1
    state.closed(this)

  fun ref listening(port: U16) =>
    _h.assert_eq[U16](33, port)
    announced = announced + 1

  fun ref accept(fd: U32, store: _VerifiedPairStore iso)
    : net.TCPConnectionActor
  =>
    _h.assert_eq[U32](12, fd)
    dial(consume store)

  fun ref dial(store: _VerifiedPairStore iso): net.TCPConnectionActor =>
    transfers = transfers + 1
    _store = consume store
    child

  fun ref cancel(target: net.TCPConnectionActor) =>
    _h.assert_true(target is child)
    cancels = cancels + 1

  fun ref report(value: _PairResult) => results.push(value)

  fun ref reject() ? =>
    try state.accept(this, 19)? else return end
    error

  fun ref check(reason: String) ? =>
    _h.assert_eq[USize](0, announced)
    _h.assert_eq[USize](0, transfers)
    result(reason)?

  fun ref result(reason: String) ? =>
    _h.assert_true(state.worker() is _Finished)
    _h.assert_eq[USize](1, results.size())
    _h.assert_eq[String](reason, results(0)? as String)

  fun ref finish(started: Bool) ? =>
    let listener = _disk.spec.role is _CoordListenerRole
    _h.assert_eq[USize](if listener then 2 else 0 end, alarms.size())
    _h.assert_true(state.worker() is None)
    let timed = listener and not started
    if started then
      state.started(this, child)
      _h.assert_true(state.live(child))
    end
    if listener then state.expired(this, alarms(1)?, true) end
    _h.assert_eq[USize](if timed then 1 else 0 end, cancels)
    state.stop(this, "peer / cancelled")
    stop()
    state.started(this, child)
    _h.assert_false(state.live(child))
    _h.assert_true(state.worker() is _Finished)
    _h.assert_eq[USize](1, cancels)
    let detail =
      "peer / cancelled / checkpoint / storage / close pending failed"
    let done: _PairResult = if started then U64(9) else detail end
    state.settled(this, _TestAccepted, done)
    _h.assert_eq[USize](0, results.size())
    _h.assert_true(_disk.open() is _StoreLocked)
    (_store as _VerifiedPairStore).dispose()
    state.settled(this, child, done)
    _h.assert_true(state.worker() is _Finished)
    state.settled(this, child, done)
    if started then result("peer / cancelled")?
    elseif timed then result("setup / deadline exceeded / " + detail)?
    else result(detail)?
    end
