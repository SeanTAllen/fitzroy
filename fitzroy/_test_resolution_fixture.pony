use files = "files"
use pt = "pony_test"

class \nodoc\ _ResolutionProbe is _LedgerOps
  let _dir: files.FilePath
  let _fault: String
  var hit: Bool = false
  var locked: Bool = true
  var action: ({ref(String)} | None) = None
  embed attempted: Array[String] = Array[String]
  embed done: Array[String] = Array[String]
  var _watch: Bool = false

  new create(dir: files.FilePath, fault: String = "") =>
    _dir = dir
    _fault = fault

  fun ref fail_unlock(): Bool => fail("unlock")

  fun ref fail(point: String): Bool =>
    attempted.push(point)
    if _watch then locked = locked and _WriterFixture.held(_dir) end
    if point == _fault then
      hit = true
      return true
    end
    false

  fun ref after(point: String) =>
    if point == "verified" then _watch = true end
    if _watch then locked = locked and _WriterFixture.held(_dir) end
    done.push(point)
    match action
    | let run: {ref(String)} => run(point)
    end

  fun tried(name: String): Bool =>
    attempted.contains(name, {(l, r) => l == r })

  fun completed(name: String): Bool =>
    done.contains(name, {(l, r) => l == r })

  fun ref reset() =>
    attempted.clear()
    done.clear()

  fun idle(h: _SnapCheck) =>
    h.assert_eq[USize](0, attempted.size())
    h.assert_eq[USize](0, done.size())
    h.assert_true(locked)

primitive \nodoc\ _Resolution
  fun open(
    d: files.FilePath,
    io: (_LedgerOps | None) = None)
    : _VerifiedLedger ?
  =>
    let path = _WriterFixture.restricted(d)?
    let opener = _OpenLedger(path, _ReceiverFixture.id(), io)
    let owner = _WriterFixture.drive(opener)?
    match io
    | let probe: _ResolutionProbe => probe.reset()
    end
    owner

  fun session(d: files.FilePath, epoch: U64, io: (_LedgerOps | None) = None)
    : _FencedLedger ?
  =>
    let v = open(d, io)?
    let session' = v.fence(_SegmentFixture.binding()?, epoch) as _FencedLedger
    match io
    | let probe: _ResolutionProbe => probe.reset()
    end
    session'

  fun check(
    h: _SnapCheck,
    s: _History,
    fence: U64,
    cut: USize,
    next: _LedgerNext,
    location: (_PreparedLocation | None) = None)
    ?
  =>
    let verified = open(s.dir)?
    verified.dispose()
    h.assert_is[(_PreparedLocation | None)](location, verified.location)
    let state = verified.manifest as _LedgerState
    _CheckManifest.check(h, s.binding, fence, s.head(cut)?, next, state)?
    _Snapshots.read(h, s, cut, s.dir)?

  fun decision(s: _History, fence: U64, cut: USize): _WorkerDecision ? =>
    match \exhaustive\ s.head(cut)?
    | None => _WorkerDecision.genesis(s.binding, fence)
    | let r: _LedgerReceipt =>
      _WorkerDecision.checkpoint(s.binding, fence, _LedgerFixture.copy(r)?)
    end

  fun recover_at(s: _History, epoch: U64, cut: USize): _ReadyLedger ? =>
    let worker = decision(s, epoch, cut)?
    session(s.dir, epoch)?.reconcile(worker) as _ReadyLedger

  fun other(b: _LedgerBinding): _LedgerBinding ? =>
    _LedgerBinding(b.receiver, _ReceiverFixture.other(), b.stream, b.schema)?

  fun remnants(d: files.FilePath): _History ? =>
    let s = _WriterFixture.seed(d, false)?
    s.publish(1, _LedgerAborted(s.receipts(1)?))?
    _CoordApp.write_raw(_ReceiverFixture.path(d, "attempt.100.2")?, "scratch")?
    s
