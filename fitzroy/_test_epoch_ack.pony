use pt = "pony_test"

class \nodoc\ iso _TestEpochAck is pt.UnitTest
  fun name(): String => "committed/coord/epoch/ack"

  fun apply(h: pt.TestHelper) ? =>
    let f = _TestWorkerFixture
    let s = _PairFixture.counters()?
    let one = s.save(h)?
    let id = f.id()
    let digest = one.digest
    let wire = s.left.wire_description
    let good = _ActionRestoreCurrent(1, 3, 7, digest)
    let next = _RecoverMsg(id, 8, good)
    let same = _PairProposal(wire, next)
    let cases: Array[_PairProposal] val =
      [ _PairProposal("", next)
        _PairProposal(wire, _RecoverMsg(f.other(), 8, good))
        _PairProposal(wire, _RecoverMsg(id, 9, good))
        _change(wire, _ActionFresh)
        _change(wire, _ActionDiscardPreparedAndRestoreCurrent(1, 3, 7, digest))
        _change(wire, _ActionRollForwardPrepared(1, 3, 7, digest))
        _change(wire, _ActionRestoreCurrent(2, 3, 7, digest))
        _change(wire, _ActionRestoreCurrent(1, 4, 7, digest))
        _change(wire, _ActionRestoreCurrent(1, 3, 6, digest))
        _change(wire, _ActionRestoreCurrent(1, 3, 7, _LedgerFixture.bytes(3)))
        same ]
    for reply in cases.values() do
      let c = _TestPairDisk(h, s.left where current = one.connector)?
      let l = _TestPairDisk(h, s.right where current = one.listener)?
      _check(h, c, l, 8, reply, reply is same)?
    end
    _late(h, s)?
    _variants(h, s, one)?

  fun _variants(h: pt.TestHelper, s: _PairSample, one: _SavedPair) ? =>
    (let pair, let meta) = one.resume(h, s)?
    pair.run("a")? as None
    let next = _PairSample(s.left, s.right, pair, 8, s.receipt, meta)?
    let two = next.save(h)?
    let wire = s.left.wire_description
    let id = _TestWorkerFixture.id()
    for roll in [true; false].values() do
      for change in [as USize: 0; 1; 2; 3; 4].values() do
        let cp: U64 = if change == 1 then 2 else 1 end
        let pos: U64 = if change == 2 then 4 else 3 end
        let ep: U64 = if change == 3 then 6 else 7 end
        let digest = if change == 4 then two.digest else one.digest end
        let action =
          if roll then _ActionRollForwardPrepared(cp, pos, ep, digest)
          else _ActionDiscardPreparedAndRestoreCurrent(cp, pos, ep, digest)
          end
        let c = _TestPairDisk(h, s.left, 8 where current = one.connector)?
        let current = if not roll then one.listener end
        let prep = if roll then one.listener else two.listener end
        let l = _TestPairDisk(h, s.right, 8, None, current, prep)?
        let reply = _PairProposal(wire, _RecoverMsg(id, 9, action))
        _check(h, c, l, 9, reply, change == 0)?
      end
      let empty = _TestPairDisk(h, s.left)?
      let peer = _TestPairDisk(h, s.right)?
      if roll then peer.add("pair.prepared", one.listener)? end
      let wrong =
        if roll then _ActionFresh else _ActionDiscardPreparedAndFresh end
      _check(h, empty, peer, 8, _change(wire, wrong), false)?
    end

  fun _check(
    h: pt.TestHelper,
    c: _TestPairDisk,
    l: _TestPairDisk,
    active: U64,
    reply: _PairProposal,
    accept: Bool)
    ?
  =>
    let a = c.run()? as _VerifiedPairStore
    let b = l.run()? as _VerifiedPairStore
    let r = a.reserve(b.summary() as _PairSummary) as _ReservedPair
    let adopted = b.adopt(r.message) as _AdoptedPair
    let result = r.confirm(_PairReady(reply))
    if accept then
      (result as _ConfirmedPair).dispose()
      _TestEpoch.disk(h, c, active, active, false)?
    else
      result as String
      _TestEpoch.disk(h, c, active, active - 1, false)?
      r.confirm(adopted.ready) as String
    end
    _TestEpoch.disk(h, l, active, 0)?
    adopted.dispose()

  fun _change(wire: String, action: _RecoveryAction): _PairProposal =>
    _PairProposal(wire, _RecoverMsg(_TestWorkerFixture.id(), 8, action))

  fun _late(h: pt.TestHelper, s: _PairSample) ? =>
    let c = _TestPairDisk(h, s.left)?
    let l = _TestPairDisk(h, s.right)?
    let left = c.run()? as _VerifiedPairStore
    let right = l.run()? as _VerifiedPairStore
    let first = left.reserve(right.summary() as _PairSummary) as _ReservedPair
    let prior = right.adopt(first.message) as _AdoptedPair
    let late = prior.ready
    first.dispose()
    prior.dispose()
    let a = c.run()? as _VerifiedPairStore
    let b = l.run()? as _VerifiedPairStore
    let next = a.reserve(b.summary() as _PairSummary) as _ReservedPair
    let current = b.adopt(next.message) as _AdoptedPair
    next.confirm(late) as String
    _TestEpoch.disk(h, c, 9, 7, false)?
    _TestEpoch.disk(h, l, 9, 0)?
    current.dispose()
    _TestEpoch.run(h, c, l, 10, 7)?
