use files = "files"
use pt = "pony_test"

class \nodoc\ iso _TestWriterHistory is pt.UnitTest
  fun name(): String => "ledger/writer/history"

  fun apply(h: pt.TestHelper) ? =>
    let root = _ReceiverFixture.root(h)?
    let gen =
      recover
        pt.Generators.zip2[U16, U8](pt.Generators.u16(), pt.Generators.u8(0, 5))
      end
    h.for_all[(U16, U8)](gen)(
      {(sample, check)(root) =>
        try
          (let mask, let cut) = sample
          let dir = files.FilePath.mkdtemp(root, "history")?
          let s = _History(dir)?
          let n = cut.usize()
          let prepared = (mask and 1) == 1
          let promoted = (mask and 2) == 2
          let total = if prepared then n + 1 else n end
          var work: USize = 0
          var i: USize = 0
          while i < total do
            let data: _Bytes = [0; i.u8(); 255]
            let records: Array[_Bytes] val =
              match (mask >> ((i * 2) + 3).u16()) and 3
              | 0 => []
              | 1 => ["".array()]
              | 2 => [data]
              else [data; "".array()]
              end
            let pos = (i.u64() * 3) + 2
            s.add(4 + i.u64(), pos, pos + 1, records)?
            work = work + records.size() + 2
            i = i + 1
          end
          let next = if prepared then _LedgerPrepared(s.receipts(n)?) end
          let where_at =
            if prepared then
              if promoted then _Promoted
              else
                let epoch = (4 + n).string()
                let name: String = "attempt." + epoch + "." + (n + 1).string()
                _WriterFixture.move(s, total, name)?
                _AtAttempt
              end
            end
          let fence = 4 + n.u64()
          let head = s.head(n)?
          let state =
            _RestoreLedger(s.binding, fence, head, next) as _LedgerState
          let newer = state.reconnect(s.binding, 11) as _LedgerState
          let latest = newer.reconnect(s.binding, 25) as _LedgerState
          let expected = if (mask and 4) == 0 then state else latest end
          s.put(expected)?
          let driver = _DriveWriter(check, _WriterFixture.restricted(dir)?)
          let owner = driver.verified(where_at)?
          try
            let actual = owner.manifest as _LedgerState
            _CheckManifest.check(
              check, s.binding, expected.fence, head, next, actual)?
            check.assert_eq[USize](work, driver.io.work)
            check.assert_eq[USize](total, driver.io.opens)
            check.assert_eq[USize](
              if prepared then 2 else 1 end, driver.io.probes)
            _Snapshots.read(check, s, n, dir)?
          else error
          then
            owner.dispose()
          end
          _WriterFixture.reopen(dir)?
        else check.fail("writer verification failed for generated history")
        end
      })?

class \nodoc\ iso _TestWriterAuthority is pt.UnitTest
  fun name(): String => "ledger/writer/authority"

  fun apply(h: pt.TestHelper) ? =>
    let f = _ReceiverFixture
    let d = f.root(h)?
    _LedgerStorage.init(d, f.gen()) as _Bytes
    _identity(h, d)?
    let init = f.path(d, "receiver.init")?
    h.assert_true(init.mkdir())
    _DriveWriter(h, d)() as String
    h.assert_true(init.remove())
    h.assert_true(f.path(d, "receiver")?.remove())
    _DriveWriter(h, d)() as String
    h.assert_false(f.path(d, "receiver")?.exists())
    for fault in ["missing"; "chain"; "alternate"].values() do
      let s = _Snapshots.history(h)?
      _identity(h, s.dir)?
      s.add(10, 11, 12, [])?
      s.publish(3, _LedgerPrepared(s.receipts(3)?))?
      h.assert_true(s.file(4)?.remove())
      let cp =
        match fault
        | "missing" =>
          h.assert_true(s.file(2)?.remove())
          "2"
        | "chain" =>
          let other = _ExpectedInterval(2, 5, 6, ["added".array()])
          s.write(2, other, s.receipts(0)?)?
          "3"
        else
          let other = _ExpectedInterval(9, 8, 10, ["lost".array()])
          s.write(3, other, s.receipts(1)?)?
          "3"
        end
      let before = _WriterInventory(s.dir)?
      let driver = _DriveWriter(h, s.dir)
      driver.reject("receiver / verify / " + cp + " / ")?
      h.assert_eq[USize](0, driver.io.probes)
      before.check(h)?
    end

  fun _identity(h: pt.TestHelper, d: files.FilePath) ? =>
    let wrong = _DriveWriter(h, d where id = _ReceiverFixture.other())
    wrong.reject("identity mismatch")?
    h.assert_eq[USize](0, wrong.io.opens + wrong.io.probes)
    let lock = _LedgerStorage.load(d, _ReceiverFixture.id()) as _LockedLedger
    let busy = _DriveWriter(h, d)
    h.assert_true(busy() is _StoreLocked)
    h.assert_eq[USize](0, busy.io.opens + busy.io.probes + busy.io.syncs)
    lock.dispose()

class \nodoc\ iso _TestWriterSuccessor is pt.UnitTest
  fun name(): String => "ledger/writer/successor"

  fun apply(h: pt.TestHelper) ? =>
    let f = _ReceiverFixture
    let b = _SegmentFixture.binding()?
    let max = U64.max_value()
    let z = _LedgerFixture.bytes(0)
    let last = _LedgerReceipt(b, 9, max, max - 1, z, max, 0, z)
    let prior = _LedgerReceipt(b, 9, max - 1, max - 2, z, max - 1, 0, z)
    h.assert_eq[U64](1, _LedgerSuccessor(None) as U64)
    h.assert_eq[U64](max, _LedgerSuccessor(prior) as U64)
    h.assert_true(_LedgerSuccessor(last) is None)
    for mode in ["unbound"; "empty"; "full"; "aborted"].values() do
      let d = f.root(h)?
      let s = _History(d)?
      let cut: USize =
        if (mode == "full") or (mode == "aborted") then 1 else 0 end
      if mode == "full" then s.add(1, 1, max, [])? end
      let next =
        if mode == "aborted" then
          s.add(3, 2, 3, [])?
          s.add(9, 4, 5, [])?
          _WriterFixture.move(s, 2, "attempt.9.2")?
          _CoordApp.write_raw(f.path(d, "attempt.100.2")?, "scratch")?
          _LedgerAborted(s.receipts(1)?)
        end
      if mode != "unbound" then s.publish(cut, next)? end
      _CoordApp.write_raw(f.path(d, "receiver.tmp")?, "partial")?
      _CoordApp.write_raw(s.file(cut + 2)?, "unknown")?
      let before = _WriterInventory(d)?
      let owner = _DriveWriter(h, d).verified(None)?
      owner.dispose()
      if mode == "unbound" then
        let unbound = owner.manifest as _UnboundLedger
        h.assert_array_eq[U8](f.id(), unbound.receiver)
      else
        _CheckManifest.check(
          h, b, 100, s.head(cut)?, next, owner.manifest as _LedgerState)?
      end
      before.check(h)?
      let path = s.file(cut + 1)?
      _CoordApp.write_raw(path, "extra")?
      _DriveWriter(h, d).reject("unexpected promotion")?
      h.assert_array_eq[U8]("extra".array(), _ReadAllBytes(path)?)
      h.assert_true(path.remove())
      h.assert_true(path.mkdir())
      _DriveWriter(h, d).reject("invalid file")?
    end

class \nodoc\ iso _TestWriterLocation is pt.UnitTest
  fun name(): String => "ledger/writer/location"

  fun apply(h: pt.TestHelper) ? =>
    for cut in [as USize: 0; 1].values() do
      for attempt in ["missing"; "file"; "dir"].values() do
        for promoted in ["missing"; "file"; "dir"].values() do
          _case(h, cut, attempt, promoted)?
        end
      end
    end

  fun _case(h: pt.TestHelper, cut: USize, a: String, p: String) ? =>
    let f = _ReceiverFixture
    let d = f.root(h)?
    let s = _History(d)?
    if cut > 0 then s.add(1, 1, 2, [])? end
    let epoch = _SegmentFixture.epoch()
    s.add(epoch, 4, 5, ["value".array()])?
    let next = _LedgerPrepared(s.receipts(cut)?)
    let state = _RestoreLedger(s.binding, epoch + 2, s.head(cut)?, next)
    s.put(state as _LedgerState)?
    let cp: String = (cut + 1).string()
    let attempt = f.path(d, "attempt.9223372036854775809." + cp)?
    let decoy = f.path(d, "attempt.9223372036854775811." + cp)?
    let promoted = s.file(cut + 1)?
    let data = _ReadAllBytes(promoted)?
    _CoordApp.write_raw(decoy, data)?
    h.assert_true(promoted.remove())
    _place(attempt, a, data)?
    _place(promoted, p, data)?
    let before = _WriterInventory(d)?
    let driver = _DriveWriter(h, d)
    match (a, p)
    | ("file", "missing") => driver.verified(_AtAttempt)?.dispose()
    | ("missing", "file") => driver.verified(_Promoted)?.dispose()
    | ("missing", "missing") => driver.reject("missing preparation")?
    | ("file", "file") => driver.reject("two prepared files")?
    else driver.reject("invalid file")?
    end
    before.check(h)?

  fun _place(path: files.FilePath, how: String, data: _Bytes) ? =>
    match how
    | "file" => _CoordApp.write_raw(path, data)?
    | "dir" => if not path.mkdir() then error end
    end

class \nodoc\ iso _TestWriterAgreement is pt.UnitTest
  fun name(): String => "ledger/writer/agreement"

  fun apply(h: pt.TestHelper) ? =>
    for promoted in [false; true].values() do
      for kind in ["epoch"; "other"; "short"; "extra"].values() do
        let s = _WriterFixture.seed(_ReceiverFixture.root(h)?, true)?
        let path = s.file(2)?
        let data = _ReadAllBytes(path)?
        let reason =
          match kind
          | "short" =>
            _WriteAllBytes(path, data.trim(0, data.size() - 1))?
            "read"
          | "extra" =>
            _WriteAllBytes(path, _Join([data; "!"]))?
            "read invalid data"
          else
            let epoch: U64 = if kind == "epoch" then 10 else 9 end
            let value = if kind == "other" then "lost" else "held" end
            let alt =
              _ExpectedInterval(epoch, 4, 7, ["".array(); value.array()])
            s.write(2, alt, s.receipts(0)?)?
            if kind == "epoch" then "header mismatch" else "read mismatch" end
          end
        if not promoted then _WriterFixture.move(s, 2, "attempt.9.2")? end
        let before = _WriterInventory(s.dir)?
        _DriveWriter(h, s.dir).reject("receiver / successor / 2 / " + reason)?
        before.check(h)?
      end
    end

class \nodoc\ iso _TestWriterFaults is pt.UnitTest
  fun name(): String => "ledger/writer/faults"

  fun apply(h: pt.TestHelper) ? =>
    let d = _ReceiverFixture.root(h)?
    let s = _History(d)?
    _stat(h, d, "committed-stat")?
    s.add(2, 1, 3, ["seen".array()])?
    s.add(9, 4, 7, ["".array(); "held".array()])?
    s.publish(1, _LedgerPrepared(s.receipts(1)?))?
    _stat(h, d, "attempt-stat")?
    _WriterFixture.move(s, 2, "attempt.9.2")?
    _stat(h, d, "committed-stat")?
    let before = _WriterInventory(d)?
    for point in
      [ "lock"; "unlock"; "open"; "read"; "read-close"
        "segment-open"; "header"; "next"; "segment-close"
        "attempt-stat"; "prepared-open"; "prepared-header"; "prepared-next"
        "prepared-close"; "verified" ].values()
    do
      _fault(h, d, point, 0)?
    end
    _fault(h, d, "next", 1)?
    _fault(h, d, "prepared-next", 1)?
    _fault(h, d, "prepared-next", 2)?
    before.check(h)?

  fun _stat(h: pt.TestHelper, d: files.FilePath, point: String) ? =>
    let driver = _DriveWriter(h, d, point)
    driver.reject(point + " failed")?
    h.assert_true(driver.io.trace.hit)
    let owner = _DriveWriter(h, d)() as _VerifiedLedger
    owner.dispose()

  fun _fault(h: pt.TestHelper, d: files.FilePath, point: String, skip: USize)
    ?
  =>
    let driver = _DriveWriter(h, d, point, skip)
    let message = driver() as String
    let calls = driver.io.trace.calls
    h.assert_true(driver.io.trace.hit, point)
    h.assert_false(calls.contains("verified", {(l, r) => l == r }), point)
    if point == "verified" then
      h.assert_eq[USize](1, driver.io.syncs)
      h.assert_true(message.contains("directory sync failed"))
    else
      h.assert_eq[USize](0, driver.io.syncs)
    end
    if point.at("prepared-") then
      h.assert_true(message.at("receiver / successor / 2 / "), message)
      if point == "prepared-open" then
        h.assert_eq[String]("receiver / successor / 2 / open failed", message)
      elseif point == "prepared-close" then
        h.assert_true(message.contains("close failed"), message)
      end
    end
    _DriveWriter(h, d).verified(_AtAttempt)?.dispose()

class \nodoc\ iso _TestWriterLifetime is pt.UnitTest
  fun name(): String => "ledger/writer/lifetime"

  fun apply(h: pt.TestHelper) ? =>
    let f = _WriterFixture
    let d = _ReceiverFixture.root(h)?
    f.seed(d, false)?
    let before = _WriterInventory(d)?
    let first = _DriveWriter(h, d)
    let owner = first.verified(_AtAttempt)?
    h.assert_array_eq[String](
      [ "lock"; "unlock"; "segment-open"; "header"; "record"; "segment-close"
        "trailer"; "committed-stat"; "attempt-stat"; "prepared-open"
        "prepared-header"; "prepared-record"; "prepared-record"
        "prepared-trailer"; "prepared-close"; "verified" ],
      first.io.trace.calls)
    owner.dispose()
    let fresh = _DriveWriter(h, d).verified(_AtAttempt)?
    first.retired()
    owner.dispose()
    h.assert_true(f.held(d))
    fresh.dispose()
    var cancel: USize = 0
    repeat
      let driver = _DriveWriter(h, d)
      var i: USize = 0
      while i < cancel do
        match driver.opener.step()
        | _StepProgress => h.assert_true(f.held(d))
        | let done: _VerifiedLedger =>
          done.dispose()
          before.check(h)?
          return
        else error
        end
        i = i + 1
      end
      driver.opener.dispose()
      driver.retired()
      f.reopen(d)?
      cancel = cancel + 1
    until cancel > 20 end
    h.fail("writer did not complete in 20 steps")
