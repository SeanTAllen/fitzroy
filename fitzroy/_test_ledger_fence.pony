use files = "files"
use pt = "pony_test"

class \nodoc\ iso _TestLedgerFence is pt.UnitTest
  fun name(): String => "ledger/resolution/fence"

  fun apply(h: pt.TestHelper) ? =>
    let f = _ReceiverFixture
    let d = f.root(h)?
    let s = _History(d)?
    let b = s.binding
    let wrong = _LedgerBinding(f.other(), b.lineage, b.stream, b.schema)?
    let decoy = f.path(d, "attempt.1.1")?
    _CoordApp.write_raw(decoy, "keep")?
    _reject(h, d, wrong, 1, _LedgerMismatch)?
    _reject(h, d, b, 0, _LedgerInvalid)?
    let io = _ResolutionProbe(d)
    let v = _Resolution.open(d, io)?
    let first = v.fence(b, 3) as _FencedLedger
    h.assert_array_eq[String](
      [ "fence-create"; "fence-write"; "fence-sync"; "fence-close"
        "fence-rename"; "fence-publish" ],
      io.done)
    _CheckManifest.check(h, b, 3, None, None, first.state)?
    h.assert_true(_WriterFixture.held(d))
    h.assert_array_eq[U8]("keep".array(), _ReadAllBytes(decoy)?)
    first.dispose()
    _Resolution.check(h, s, 3, 0, None)?
    _CoordApp.write_raw(f.path(d, "attempt.3.1")?, "scratch")?
    for bad in
      [ wrong
        _Resolution.other(b)?
        _LedgerBinding(b.receiver, b.lineage, "other", b.schema)?
        _LedgerBinding(b.receiver, b.lineage, b.stream, "other")? ].values()
    do
      _reject(h, d, bad, 4, _LedgerMismatch)?
    end
    for old in [as U64: 0; 1; 3].values() do
      _reject(h, d, b, old, _LedgerStale)?
    end
    _Resolution.recover_at(s, 4, 0)?.dispose()
    h.assert_false(f.path(d, "attempt.3.1")?.exists())
    let max = U64.max_value()
    s.add(4, 1, max, [])?
    s.put(_RestoreLedger(b, 4, s.head(1)?, None) as _LedgerState)?
    let scratch = f.path(d, "attempt.4.2")?
    _CoordApp.write_raw(scratch, "scratch")?
    _Resolution.recover_at(s, max, 1)?.dispose()
    h.assert_false(scratch.exists())
    _Resolution.check(h, s, max, 1, None)?
    _reject(h, d, b, max, _LedgerStale)?
    _reject(h, d, b, 0, _LedgerStale)?
    _last(h)?

  fun _last(h: pt.TestHelper) ? =>
    let d = _ReceiverFixture.root(h)?
    let s = _History(d)?
    let b = s.binding
    let max = U64.max_value()
    let z = _LedgerFixture.bytes(0)
    let last = _LedgerReceipt(b, 9, max, max - 1, z, max, 0, z)
    s.put(_RestoreLedger(b, 9, last, None) as _LedgerState)?
    // Exercise the fence without constructing a full U64 history.
    let probe = _ResolutionProbe(d)
    (let dir, let manifest) =
      _LedgerStorage._load(d, b.receiver, probe)
        as (_LedgerDirectory, _LedgerManifest)
    try
      probe.reset()
      let next = _FenceLedger(dir, manifest, b, 10) as _LedgerState
      h.assert_false(probe.tried("reclaim-scratch"))
      _CheckManifest.check(h, b, 10, last, None, next)?
      let saved = _LedgerManifestIO.read(dir) as _LedgerState
      _CheckManifest.check(h, b, 10, last, None, saved)?
    else error
    then
      dir.dispose()
    end

  fun _reject(
    h: pt.TestHelper,
    d: files.FilePath,
    b: _LedgerBinding,
    session: U64,
    expected: _LedgerError)
    ?
  =>
    let before = _WriterInventory(d)?
    let io = _ResolutionProbe(d)
    let v = _Resolution.open(d, io)?
    h.assert_is[_LedgerError](expected, v.fence(b, session) as _LedgerError)
    h.assert_true(v.fence(b, session) is _LedgerClosed)
    io.idle(h)
    before.check(h)?
    _Resolution.open(d)?.dispose()

class \nodoc\ iso _TestLedgerReclaim is pt.UnitTest
  fun name(): String => "ledger/resolution/reclaim"

  fun apply(h: pt.TestHelper) ? =>
    for old in ["absent"; "regular"; "dir"].values() do
      for scratch in ["absent"; "regular"; "dir"].values() do
        _case(h, old, scratch)?
      end
    end
    let f = _ReceiverFixture
    let d = f.root(h)?
    let s = _WriterFixture.seed(d, false)?
    let decoy = f.path(d, "attempt.100.2")?
    _CoordApp.write_raw(decoy, "keep")?
    let io = _ResolutionProbe(d, "abort-publish")
    let waiting = _Resolution.session(d, 101, io)?
    h.assert_false(io.hit)
    let worker = _Resolution.decision(s, 101, 1)?
    waiting.reconcile(worker) as String
    h.assert_true(io.hit)
    let scratch = f.path(d, "attempt.101.2")?
    _CoordApp.write_raw(scratch, "scratch")?
    let attempt = f.path(d, "attempt.9.2")?
    h.assert_true(attempt.exists())
    _Resolution.recover_at(s, 102, 1)?.dispose()
    h.assert_false(attempt.exists() or scratch.exists())
    h.assert_array_eq[U8]("keep".array(), _ReadAllBytes(decoy)?)
    _Resolution.check(h, s, 102, 1, _LedgerAborted(s.receipts(1)?))?

  fun _case(h: pt.TestHelper, old: String, scratch: String) ? =>
    let f = _ReceiverFixture
    let d = f.root(h)?
    let s = _Resolution.remnants(d)?
    let a = f.path(d, "attempt.9.2")?
    let b = f.path(d, "attempt.100.2")?
    _place(a, old)?
    _place(b, scratch)?
    let other = f.path(d, "attempt.99.2")?
    _CoordApp.write_raw(other, "keep")?
    _CoordApp.write_raw(s.file(3)?, "later")?
    let io = _ResolutionProbe(d)
    let verified = _Resolution.open(d, io)?
    let result = verified.fence(s.binding, 101)
    let expected = _LedgerAborted(s.receipts(1)?)
    if (old == "dir") or (scratch == "dir") then
      result as String
      h.assert_false(io.tried("fence-clean") or io.tried("reclaimed"))
      if old == "dir" then
        h.assert_true(files.FileInfo(a)?.directory)
        h.assert_false(io.tried("reclaim-scratch"))
        if scratch == "regular" then
          h.assert_array_eq[U8]("scratch".array(), _ReadAllBytes(b)?)
        elseif scratch == "absent" then
          h.assert_false(b.exists())
        end
      else
        h.assert_false(a.exists())
        h.assert_true(io.tried("reclaim-scratch"))
        h.assert_eq[Bool](old == "regular", io.completed("reclaim-aborted"))
      end
      if scratch == "dir" then h.assert_true(files.FileInfo(b)?.directory) end
      _Resolution.check(h, s, 100, 1, expected)?
    else
      (result as _FencedLedger).dispose()
      h.assert_false(a.exists() or b.exists())
      _Resolution.check(h, s, 101, 1, expected)?
      h.assert_eq[String]("reclaim-aborted", io.attempted(0)?)
      h.assert_eq[String]("reclaim-scratch", io.attempted(1)?)
      h.assert_eq[String]("reclaimed", io.attempted(2)?)
      h.assert_eq[String]("fence-clean", io.attempted(3)?)
      h.assert_eq[Bool](old == "regular", io.completed("reclaim-aborted"))
      h.assert_eq[Bool](scratch == "regular", io.completed("reclaim-scratch"))
      let fresh = _ResolutionProbe(d)
      let retry = _Resolution.open(d, fresh)?
      (retry.fence(s.binding, 102) as _FencedLedger).dispose()
      h.assert_eq[String]("reclaimed", fresh.done(0)?)
      h.assert_true(fresh.locked)
    end
    h.assert_true(io.locked)
    h.assert_array_eq[U8]("keep".array(), _ReadAllBytes(other)?)
    h.assert_array_eq[U8]("later".array(), _ReadAllBytes(s.file(3)?)?)

  fun _place(path: files.FilePath, kind: String) ? =>
    if kind == "regular" then return end
    if not path.remove() then error end
    if (kind == "dir") and (not path.mkdir()) then error end
