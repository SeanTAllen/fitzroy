use pt = "pony_test"

primitive \nodoc\ _TestEpoch
  fun disk(
    h: pt.TestHelper,
    d: _TestPairDisk,
    epoch: U64,
    floor: U64,
    held: Bool = true)
    ?
  =>
    let f = _TestWorkerFixture
    let p = _TestPairFiles(d.spec.role)?
    let want = p.bytes(f.id(), epoch, floor where job = d.spec)?
    file(h, d, "pair.epoch", want)?
    _WorkerLocks(h, d.dir, false, held, "pair.lock")?

  fun file(
    h: pt.TestHelper,
    d: _TestPairDisk,
    name: String,
    expected: (_Bytes | None))
    ?
  =>
    let path = _TestWorkerFixture.file(d.dir, name)?
    match expected
    | let data: _Bytes =>
      h.assert_array_eq[U8](data, _ReadAllBytes(path)?, name)
    else h.assert_false(path.exists(), name)
    end

  fun run(
    h: pt.TestHelper,
    c: _TestPairDisk,
    l: _TestPairDisk,
    active: U64,
    floor: U64)
    : _RecoverMsg ?
  =>
    let left = c.run()? as _VerifiedPairStore
    let right = l.run()? as _VerifiedPairStore
    let peer = right.summary() as _PairSummary
    let r = left.reserve(peer) as _ReservedPair
    let msg = r.message.recover_msg
    h.assert_eq[U64](active, msg.active_epoch)
    h.assert_array_eq[U8](_TestWorkerFixture.id(), msg.cluster_id)
    h.assert_eq[U64](floor, r.installed.min_peer_epoch)
    left.dispose()
    left.reserve(peer) as String
    disk(h, c, active, floor)?
    file(h, c, "pair.pending", None)?
    let a = right.adopt(r.message) as _AdoptedPair
    right.dispose()
    right.summary() as String
    right.adopt(r.message) as String
    disk(h, l, active, 0)?
    file(h, l, "pair.pending", None)?
    h.assert_is[_VerifiedPairStore](right, a.saved)
    h.assert_eq[U64](active, a.installed.epoch)
    let done = r.confirm(a.ready) as _ConfirmedPair
    r.dispose()
    r.confirm(a.ready) as String
    disk(h, c, active, active)?
    h.assert_is[_VerifiedPairStore](left, done.saved)
    h.assert_eq[U64](active, done.installed.min_peer_epoch)
    done.dispose()
    done.dispose()
    a.dispose()
    a.dispose()
    disk(h, c, active, active, false)?
    disk(h, l, active, 0, false)?
    msg

  fun reject(h: pt.TestHelper, c: _TestPairDisk, l: _TestPairDisk) ? =>
    let left = c.run()? as _VerifiedPairStore
    let right = l.run()? as _VerifiedPairStore
    left.reserve(right.summary() as _PairSummary) as String
    c.released(h)?
    h.assert_true(l.open() is _StoreLocked)
    right.dispose()
    l.released(h)?

class \nodoc\ iso _TestEpochBounds is pt.UnitTest
  fun name(): String => "committed/coord/epoch/bounds"

  fun apply(h: pt.TestHelper) ? =>
    let left = _TestPairFiles(_CoordConnectorRole)?
    let right = _TestPairFiles(_CoordListenerRole)?
    let bad = _PairFixture.epoch(left.spec, 7 where floor = U64(8))
    let peer_bad = _PairFixture.epoch(right.spec, 7 where floor = U64(1))
    _PairEpochFile.encode(bad) as String
    _PairEpochFile.encode(peer_bad) as String
    let values: Array[U64] val = [0; 1; 2; 3]
    for saved in values.values() do
      for floor in values.values() do
        if floor > saved then continue end
        for peer in values.values() do
          let c = _TestPairDisk(h, left.spec, saved, floor)?
          let l = _TestPairDisk(h, right.spec, peer)?
          if (peer >= floor) and (peer <= saved) then
            let msg = _TestEpoch.run(h, c, l, saved + 1, floor)?
            h.assert_true(msg.action is _ActionFresh)
          else
            _TestEpoch.reject(h, c, l)?
          end
        end
      end
    end
    let last = U64.max_value() - 1
    for interrupt in [true; false].values() do
      let c = _TestPairDisk(h, left.spec, last)?
      let l = _TestPairDisk(h, right.spec, last)?
      if interrupt then
        let owner = c.run()? as _VerifiedPairStore
        let listener = l.run()? as _VerifiedPairStore
        let summary = listener.summary() as _PairSummary
        (owner.reserve(summary) as _ReservedPair).dispose()
        listener.dispose()
        l.released(h)?
      else
        _TestEpoch.run(h, c, l, last + 1, last)?
        l.open() as String
      end
      c.open() as String
    end
