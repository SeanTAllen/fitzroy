use pt = "pony_test"

class \nodoc\ iso _TestResolutionVisibility is pt.UnitTest
  fun name(): String => "ledger/resolution/visibility"

  fun apply(h: pt.TestHelper) ? =>
    let f = _ReceiverFixture
    let d = f.root(h)?
    let s = _WriterFixture.seed(d, false)?
    let io = _ResolutionProbe(d, "head-publish")
    let active = _Resolution.session(d, 101, io)?
    let old = _SnapshotProbe
    let pinned = _LedgerSnapshot(d, old)
    h.assert_true(pinned.step() is _StepProgress)
    h.assert_eq[USize](1, old.pins)
    io.action =
      {ref(point: String)(h, s, d) =>
        if point == "promote" then
          try _Snapshots.read(h, s, 1, d)?
          else h.fail("could not replay the old head after promotion")
          end
        end
      }
    active.reconcile(_Resolution.decision(s, 101, 2)?) as String
    h.assert_true(io.hit and io.completed("promote"))
    _Snapshots.read(h, s, 2, d)?
    s.check(h, 1, pinned, old)?
    _Resolution.check(h, s, 101, 2, None)?
    _destination(h)?
    _missing(h)?
    _rename(h)?
    _unpublished(h)?

  fun _destination(h: pt.TestHelper) ? =>
    let f = _ReceiverFixture
    let d = f.root(h)?
    let s = _WriterFixture.seed(d, false)?
    let io = _ResolutionProbe(d)
    let active = _Resolution.session(d, 101, io)?
    _CoordApp.write_raw(s.file(2)?, "occupied")?
    let before = _WriterInventory(d)?
    let message = active.reconcile(_Resolution.decision(s, 101, 2)?) as String
    h.assert_true(message.contains("destination exists"))
    h.assert_false(io.tried("promote"))
    before.check(h)?
    _DriveWriter(h, d).reject("two prepared files")?
    h.assert_true(s.file(2)?.remove())
    _CoordApp.write_raw(s.file(3)?, "later")?
    _Resolution.recover_at(s, 102, 2)?.dispose()
    _DriveWriter(h, d).reject("unexpected promotion")?
    h.assert_array_eq[U8]("later".array(), _ReadAllBytes(s.file(3)?)?)
    _Snapshots.read(h, s, 2, d)?

  fun _rename(h: pt.TestHelper) ? =>
    let f = _ReceiverFixture
    let d = f.root(h)?
    let s = _WriterFixture.seed(d, false)?
    let io = _ResolutionProbe(d)
    let active = _Resolution.session(d, 101, io)?
    h.assert_true(f.path(d, "attempt.9.2")?.remove())
    let before = _WriterInventory(d)?
    let worker = _Resolution.decision(s, 101, 2)?
    let message = active.reconcile(worker) as String
    h.assert_true(message.contains("rename failed"))
    h.assert_true(io.tried("promote") and (not io.completed("promote")))
    h.assert_false(io.tried("head-clean"))
    h.assert_true(active.reconcile(worker) is _LedgerClosed)
    before.check(h)?
    _DriveWriter(h, d).reject("missing preparation")?
    _Snapshots.read(h, s, 1, d)?

  fun _missing(h: pt.TestHelper) ? =>
    let f = _ReceiverFixture
    let d = f.root(h)?
    let s = _WriterFixture.seed(d, false)?
    let active = _Resolution.session(d, 101)?
    h.assert_true(f.path(d, "attempt.9.2")?.remove())
    let message = active.reconcile(_Resolution.decision(s, 101, 1)?) as String
    h.assert_true(message.contains("remove failed"))
    _Resolution.check(h, s, 101, 1, _LedgerAborted(s.receipts(1)?))?
    _Resolution.recover_at(s, 102, 1)?.dispose()

  fun _unpublished(h: pt.TestHelper) ? =>
    let f = _ReceiverFixture
    let d = f.root(h)?
    let s = _WriterFixture.seed(d, false)?
    let io = _ResolutionProbe(d, "abort-close")
    let waiting = _Resolution.session(d, 101, io)?
    waiting.reconcile(_Resolution.decision(s, 101, 1)?) as String
    h.assert_true(io.hit)
    let tmp = _ReadAllBytes(f.path(d, "receiver.tmp")?)?
    let state = _LedgerManifestFile.decode(tmp) as _LedgerState
    let receipt = s.receipts(1)?
    let next = _LedgerAborted(receipt)
    _CheckManifest.check(h, s.binding, 101, s.head(1)?, next, state)?
    let before = _WriterInventory(d)?
    let retry = _Resolution.open(d)?
    h.assert_true(retry.fence(s.binding, 101) is _LedgerStale)
    before.check(h)?
    _Resolution.session(d, 102)?.dispose()
    h.assert_false(f.path(d, "receiver.tmp")?.exists())
    _Resolution.check(h, s, 102, 1, _LedgerPrepared(receipt), _AtAttempt)?
