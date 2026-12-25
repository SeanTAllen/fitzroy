use files = "files"
use pt = "pony_test"
use time = "time"

class \nodoc\ iso _TestPeerConfig is pt.UnitTest
  fun name(): String => "coord/peer-config"

  fun apply(h: pt.TestHelper) =>
    var i: U32 = 0
    while i <= U16.max_value().u32() do
      let port = i.u16()
      let listener = MakePeerConfig.listen(port)
      h.assert_true(listener._is_listener())
      h.assert_eq[U16](port, listener._peer_port())
      match \exhaustive\ MakePeerConfig.connect(port)
      | let peer: PeerConfig =>
        h.assert_false(peer._is_listener())
        h.assert_ne[U16](0, port)
        h.assert_eq[U16](port, peer._peer_port())
      | ZeroPeerPort =>
        h.assert_eq[U16](0, port)
        h.assert_eq[String]("peer port must be nonzero", ZeroPeerPort.string())
      end
      i = i + 1
    end

class \nodoc\ iso _TestCoordTimers is pt.UnitTest
  fun name(): String => "coord/launch-timers"

  fun apply(h: pt.TestHelper) ? =>
    let startup = _Startup(_WatchStub)
    let old = startup.start()
    startup.suspend()
    h.assert_true(startup.expired(old, true) is None)
    let active = startup.start()
    h.assert_true(startup.expired(old, false) is None)
    h.assert_true(startup.expired(old, true) is None)
    h.assert_eq[String](
      "setup / deadline exceeded", startup.expired(active, true) as String)
    h.assert_true(startup.expired(active, false) is None)
    let cancelled = startup.start()
    h.assert_eq[String](
      "setup / timer failed", startup.expired(cancelled, false) as String)
    let last = startup.start()
    startup.dispose()
    h.assert_true(startup.expired(last, true) is None)

    let app = _CoordApp.two_keyed()
    let job = app._coordinated_job("App", "rev/1", 4, 3) as _CoordinatedJob
    let c = _V2ConnectorDrainPeer(job)
    let l = _V2DrainPeer(job)
    try
      _connector(h, c)?
      _listener(h, l)?
    else error
    then
      c.link.finish()
      l.link.finish()
    end

  fun _connector(h: pt.TestHelper, c: _V2ConnectorDrainPeer) ? =>
    let link = c.link
    let q = c.requests
    q.phase = _CoordReqPlanning
    let first = link.wait.start(link, 10)
    let send = _CoordTimeout.request(link, q, c, first, true)? as _CoordReqSend
    let busy = send.control as _CoordBusy
    h.assert_eq[U64](0, busy.epoch)
    h.assert_eq[U64](0, busy.sequence)
    let old = link.wait.current as time.Timer tag
    h.assert_false(first is old)
    q.phase = _CoordReqWaitCredit
    let current = link.wait.start(link, 30)
    h.assert_true(_CoordTimeout.request(link, q, c, old, true)? is None)
    try
      _CoordTimeout.request(link, q, c, current, true)?
      h.fail("connector ignored silence deadline")
    end
    h.assert_false(link.wait.active())

  fun _listener(h: pt.TestHelper, l: _V2DrainPeer) ? =>
    let link = l.link
    let r = l.replies
    r.active_epoch = 4
    r.phase = _CoordRepRestoring
    let first = link.wait.start(link, 10)
    _progress(h, l, first)?
    r.phase = _CoordRepOpeningSink
    let next = link.wait.current as time.Timer tag
    h.assert_false(first is next)
    _progress(h, l, next)?
    let old = link.wait.current as time.Timer tag
    link.wait.cancel(link)
    h.assert_true(_CoordTimeout.reply(link, r, l, old, true)? is None)
    r.phase = _CoordRepConfirmWait
    let current = link.wait.start(link, 30)
    try
      _CoordTimeout.reply(link, r, l, current, true)?
      h.fail("listener ignored confirm deadline")
    end
    h.assert_false(link.wait.active())

  fun _progress(h: pt.TestHelper, l: _V2DrainPeer, token: time.Timer tag) ? =>
    let send =
      _CoordTimeout.reply(l.link, l.replies, l, token, true)? as _CoordRepSend
    let busy = send.control as _CoordBusy
    h.assert_eq[U64](4, busy.epoch)
    h.assert_eq[U64](0, busy.sequence)

class \nodoc\ iso _TestLatePeer is pt.UnitTest
  fun name(): String => "coord/late-peer"

  fun apply(h: pt.TestHelper) =>
    h.long_test(time.Nanos.from_seconds(5))
    _LatePeer(h)

actor \nodoc\ _LatePeer
  let _h: pt.TestHelper
  embed _startup: _Startup = _Startup(this)

  new create(h: pt.TestHelper) =>
    _h = h
    let old = _startup.start()
    let state = _ListenerDiskState(None, None, None)
    let hello = _CoordTimeout.greeting(this, state)
    h.assert_true(hello.state is state)
    // Queue an expiry immediately after the greeting, before Busy.
    expired(old, true)

  be suspend_startup() => _startup.suspend()

  be expired(timer: time.Timer tag, fired: Bool) =>
    if not fired then return end
    _h.assert_true(_startup.expired(timer, true) is None)
    _startup.dispose()
    _h.complete(true)

// Probe at startup and completion. Process exit would release any
// leaked lock and hide a missing release on the success path.
actor \nodoc\ _LockProbe is OutStream
  let _env: Env
  let _path: files.FilePath

  new create(env: Env, path: files.FilePath) =>
    _env = env
    _path = path

  be print(data: ByteSeq) =>
    match data
    | let line: String if line != "ready" =>
      // The harness waits for the two port announcements. A ready
      // callback can run after the sender has already finished.
      let done = line.at("records ")
      match \exhaustive\ _StorageUtil.open_dir_validated(_path)
      | (let dir: files.Directory, let fd: _OwnedFD, let lock: _OwnedFD) =>
        lock.dispose()
        fd.dispose()
        dir.dispose()
        if not done then _env.err.print("early unlock at " + line) end
      | _StoreLocked =>
        if done then _env.err.print("late unlock at " + line) end
      | let reason: String => _env.err.print(reason)
      end
    end
    _env.out.print(data)

  be write(data: ByteSeq) => _env.out.write(data)
  be printv(data: ByteSeqIter) => _env.out.printv(data)
  be writev(data: ByteSeqIter) => _env.out.writev(data)
  be flush() => _env.out.flush()
