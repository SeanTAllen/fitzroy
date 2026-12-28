use pt = "pony_test"

class \nodoc\ iso _TestEpochIO is pt.UnitTest
  fun name(): String => "committed/coord/epoch/io"

  fun apply(h: pt.TestHelper) ? =>
    let s = _PairFixture.counters()?
    let one = s.save(h)?
    for phase in ["reserve-"; "adopt-"; "confirm-"].values() do
      for op in
        [ "clean"; "create"; "write"; "flush"; "sync"; "close"; "rename"
          "publish" ].values()
      do
        _fail(h, s, one, phase, phase + op)?
      end
      if phase != "confirm-" then
        _fail(h, s, one, phase, "recover-clean")?
        _fail(h, s, one, phase, "recover-sync")?
      end
    end

  fun _fail(
    h: pt.TestHelper,
    s: _PairSample,
    one: _SavedPair,
    phase: String,
    point: String)
    ?
  =>
    let reserve = phase == "reserve-"
    let adopt = phase == "adopt-"
    let publish = point == (phase + "publish")
    let c = _TestPairDisk(h, s.left)?
    let l = _TestPairDisk(h, s.right)?
    let torn = "torn".array()
    if reserve then
      c.add("pair.pending", torn)?
      l.add("pair.prepared", one.listener)?
    else
      l.add("pair.pending", torn)?
    end
    let trace = _LedgerTrace(point)
    let a = c.run(if not adopt then trace end)? as _VerifiedPairStore
    let b = l.run(if adopt then trace end)? as _VerifiedPairStore
    let result = a.reserve(b.summary() as _PairSummary)
    if reserve then
      result as String
      _WorkerLocks(h, l.dir, false, true, "pair.lock")?
      b.dispose()
    else
      let r = result as _ReservedPair
      let adopted = b.adopt(r.message)
      if adopt then
        adopted as String
        _WorkerLocks(h, c.dir, false, true, "pair.lock")?
        r.dispose()
      else
        let owner = adopted as _AdoptedPair
        r.confirm(owner.ready) as String
        _WorkerLocks(h, l.dir, false, true, "pair.lock")?
        owner.dispose()
      end
    end
    h.assert_true(trace.hit, point)
    let saved: U64 = if reserve and (not publish) then 7 else 8 end
    let peer: U64 = if reserve or (adopt and (not publish)) then 7 else 8 end
    let floor: U64 = if (phase == "confirm-") and publish then 8 else 7 end
    _TestEpoch.disk(h, c, saved, floor, false)?
    _TestEpoch.disk(h, l, peer, 0, false)?
    let failed = if reserve then c else l end
    let pending = if point == "recover-clean" then torn end
    _TestEpoch.file(h, failed, "pair.pending", pending)?
    if point == "recover-sync" then
      _retry(h, c, l, reserve, saved + 1)?
    else
      let msg = _TestEpoch.run(h, c, l, saved + 1, floor)?
      if reserve then
        h.assert_true(msg.action is _ActionDiscardPreparedAndFresh)
      else
        h.assert_true(msg.action is _ActionFresh)
      end
    end
    if reserve then
      _TestEpoch.file(h, l, "pair.prepared", one.listener)?
    end
    _TestEpoch.file(h, c, "pair.tmp", None)?
    _TestEpoch.file(h, l, "pair.tmp", None)?

  fun _retry(
    h: pt.TestHelper,
    c: _TestPairDisk,
    l: _TestPairDisk,
    reserve: Bool,
    active: U64)
    ?
  =>
    let trace = _LedgerTrace
    let a = c.run(if reserve then trace end)? as _VerifiedPairStore
    let b = l.run(if not reserve then trace end)? as _VerifiedPairStore
    let r = a.reserve(b.summary() as _PairSummary) as _ReservedPair
    let adopted = b.adopt(r.message) as _AdoptedPair
    let done = r.confirm(adopted.ready) as _ConfirmedPair
    done.dispose()
    adopted.dispose()
    let start = if reserve then "reserve-create" else "adopt-create" end
    let same = {(x: String, y: String): Bool => x == y }
    h.assert_false(trace.calls.contains("recover-clean", same))
    let synced = trace.calls.find("recover-sync" where predicate = same)?
    h.assert_true(synced < trace.calls.find(start where predicate = same)?)
    _TestEpoch.disk(h, c, active, active, false)?
    _TestEpoch.disk(h, l, active, 0, false)?
