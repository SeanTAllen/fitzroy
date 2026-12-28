use pt = "pony_test"

class \nodoc\ iso _TestEpochPeer is pt.UnitTest
  fun name(): String => "committed/coord/epoch/peer"

  fun apply(h: pt.TestHelper) ? =>
    let f = _TestWorkerFixture
    let s = _PairFixture.counters()?
    let one = s.save(h)?
    let wire = s.left.wire_description
    let id = f.id()
    let cluster = f.other()
    let left = _TestPairDisk(h, s.left, 0)?
    let right = _TestPairDisk(h, s.right, 0)?
    let empty = _PairSummary(wire, id, 0, false, None, None)
    let start = _RecoverMsg(id, 1, _ActionFresh)
    let msg = _PairProposal(wire, start)
    let good = _PairClaim(_ImageMeta(1, 3, 7, _DigestBytes.zero()), one.digest)
    for peer in
      [ _PairSummary(wire, cluster, 0, false, None, None)
        _PairSummary("", id, 0, false, None, None)
        _PairSummary(wire, id, 0, true, None, None)
        _PairSummary(wire, id, 0, false, good, None)
        _PairSummary(wire, id, 0, false, None, good) ].values()
    do
      _reserve(h, left, peer)?
    end
    _adopt(h, right, _PairProposal("", start))?
    let foreign = _RecoverMsg(cluster, 1, _ActionFresh)
    _adopt(h, right, _PairProposal(wire, foreign))?
    _adopt(h, right, _PairProposal(wire, _RecoverMsg(id, 0, _ActionFresh)))?
    _adopt(h, left, msg)?
    _reserve(h, right, empty)?
    let sender = left.run()? as _VerifiedPairStore
    sender.summary() as String
    sender.dispose()
    left.released(h)?

    let c = _TestPairDisk(h, s.left where current = one.connector)?
    let other = _LedgerFixture.bytes(51)
    let wrong = _PairClaim(good.meta, other)
    let bad = _PairClaim(_ImageMeta(1, 3, 7, other), one.digest)
    let next = _ImageMeta(2, 4, 7, _DigestBytes.zero())
    for pos in [as U64: 1; 2].values() do
      let meta = _ImageMeta(2, pos, 7, _DigestBytes.zero())
      let claim = _PairClaim(meta, other)
      let summary = _PairSummary(wire, id, 7, false, claim, None)
      let accepted = try summary.state()?; true else false end
      h.assert_eq[Bool](pos == 2, accepted)
    end
    for peer in
      [ _PairSummary(wire, id, 7, false, wrong, None)
        _PairSummary(wire, id, 7, false, None, wrong)
        _PairSummary(wire, id, 7, false, bad, None)
        _PairSummary(wire, id, 7, false, good, _PairClaim(next, []))
        _PairSummary(wire, id, 7, true, None, good) ].values()
    do
      _reserve(h, c, peer)?
    end
    let zero = _DigestBytes.zero()
    for change in
      [ _ImageMeta(2, 3, 7, zero)
        _ImageMeta(1, 4, 7, zero)
        _ImageMeta(1, 3, 6, zero) ].values()
    do
      let claim = _PairClaim(change, one.digest)
      _reserve(h, c, _PairSummary(wire, id, 7, false, claim, None))?
    end
    let l = _TestPairDisk(h, s.right where current = one.listener)?
    l.add("pair.pending", "partial".array())?
    let action = _ActionRestoreCurrent(1, 3, 7, one.digest)
    for proposal in
      [ _RecoverMsg(id, 7, action)
        _RecoverMsg(cluster, 8, action)
        _RecoverMsg(id, 8, _ActionRestoreCurrent(1, 3, 7, other))
        _RecoverMsg(id, 8, _ActionRestoreCurrent(2, 3, 7, one.digest))
        _RecoverMsg(id, 8, _ActionRestoreCurrent(1, 4, 7, one.digest))
        _RecoverMsg(id, 8, _ActionRestoreCurrent(1, 3, 6, one.digest))
        _RecoverMsg(id, 8, _ActionRollForwardPrepared(1, 3, 7, one.digest))
        _RecoverMsg(id, 8, _ActionFresh) ].values()
    do
      _adopt(h, l, _PairProposal(wire, proposal))?
    end
    let prep = _TestPairDisk(h, s.right where prepared = one.listener)?
    let roll = _ActionRollForwardPrepared(1, 3, 7, other)
    _adopt(h, prep, _PairProposal(wire, _RecoverMsg(id, 8, roll)))?

    _extra(h, s, one)?

  fun _extra(h: pt.TestHelper, s: _PairSample, one: _SavedPair) ? =>
    (let pair, let meta) = one.resume(h, s)?
    pair.run("a")? as None
    let next = _PairSample(s.left, s.right, pair, 8, s.receipt, meta)?
    let two = next.save(h)?
    let c = _TestPairDisk(h, s.left, 8 where current = one.connector)?
    let l = _TestPairDisk(h, s.right, 8, None, one.listener, two.listener)?
    let b = l.run()? as _VerifiedPairStore
    let summary = b.summary() as _PairSummary
    b.dispose()
    let cur = summary.current as _PairClaim
    let swapped =
      _PairSummary(
        summary.wire,
        summary.cluster,
        8,
        false,
        _PairClaim(cur.meta, two.digest),
        summary.prepared)
    _reserve(h, c, swapped)?
    let bad = _ActionDiscardPreparedAndRestoreCurrent(1, 3, 7, two.digest)
    let msg = _RecoverMsg(summary.cluster, 9, bad)
    _adopt(h, l, _PairProposal(summary.wire, msg))?
    _TestEpoch.run(h, c, l, 9, 8)?

  fun _reserve(h: pt.TestHelper, c: _TestPairDisk, peer: _PairSummary) ? =>
    let owner = c.run()? as _VerifiedPairStore
    owner.reserve(peer) as String
    c.released(h)?
    owner.reserve(peer) as String

  fun _adopt(h: pt.TestHelper, l: _TestPairDisk, msg: _PairProposal) ? =>
    let owner = l.run()? as _VerifiedPairStore
    owner.adopt(msg) as String
    l.released(h)?
    owner.adopt(msg) as String
