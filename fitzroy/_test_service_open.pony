use pt = "pony_test"

class \nodoc\ iso _TestServiceOpen is pt.UnitTest
  fun name(): String => "ledger/service/open"

  fun apply(h: pt.TestHelper) ? =>
    let dir = _ReceiverFixture.root(h)?
    _WriterFixture.seed(dir, false)?
    let before = _WriterInventory(dir)?
    // Manifest, committed header, record and trailer, then the prepared
    // header, two records and trailer. Stop between every pair of steps.
    var n: USize = 0
    while n <= 8 do
      let f = _TestServiceFixture(h, dir)
      try
        var i: USize = 0
        while i < n do
          h.assert_eq[USize](0, f.binds)
          f.step()
          h.assert_true(_WriterFixture.held(dir))
          h.assert_eq[USize](0, f.results.size() + f.announced)
          i = i + 1
        end
        if n == 8 then
          h.assert_eq[USize](1, f.binds)
          h.assert_eq[USize](0, f.queued)
          f.cancel_service()
          f.state.failed(f)
        else
          h.assert_eq[USize](0, f.binds)
          h.assert_eq[USize](1, f.queued)
          f.cancel_service()
          f.step()
        end
        f.cancel_service()
        f.failed("receiver / cancelled")?
        h.assert_eq[USize](0, f.closes + f.announced + f.queued)
        before.check(h)?
      else error
      then f.cleanup()
      end
      n = n + 1
    end
    _errors(h)?

  fun _errors(h: pt.TestHelper) ? =>
    let r = _ReceiverFixture
    let dir = r.root(h)?
    let s = _WriterFixture.seed(dir, true)?
    let busy = _LedgerStorage.load(dir, r.id()) as _LockedLedger
    try
      let f = _TestServiceFixture(h, dir)
      f.busy = true
      _reject(f, "receiver / storage / locked")?
    else error
    then busy.dispose()
    end
    _WriterFixture.reopen(dir)?
    _reject(
      _TestServiceFixture(h, dir, r.other()),
      "receiver / storage / identity mismatch")?
    _reject(
      _TestServiceFixture(h, dir where fault = "verified"),
      "receiver / storage / directory sync failed")?

    s.publish(2, None)?
    let path = s.file(2)?
    _WriteAllBytes(path, _Join([_ReadAllBytes(path)?; "!"]))?
    let reason = "receiver / verify / 2 / read invalid data"
    _reject(_TestServiceFixture(h, dir), reason)?

  fun _reject(f: _TestServiceFixture, reason: String) ? =>
    try
      let before = _WriterInventory(f.dir)?
      f.open()?
      f.failed(reason)?
      f.h.assert_eq[USize](0, f.binds + f.announced + f.alarms.size())
      before.check(f.h)?
    else error
    then f.cleanup()
    end
