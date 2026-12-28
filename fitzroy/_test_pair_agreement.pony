use pt = "pony_test"

class \nodoc\ iso _TestPairPrepare is pt.UnitTest
  fun name(): String => "committed/coord/image/prepare"

  fun apply(h: pt.TestHelper) ? =>
    let p = _PairFixture.counters()?
    let b = p.receipt.binding
    let f = _TestCommittedFixture
    let out = _CaptureImage
    let inconsistent = "checkpoint / write / inconsistent output decision"
    let invalid = "checkpoint / write / invalid checkpoint metadata"
    let position = "checkpoint / write / position mismatch"
    let request = p.request
    for n in [as U64: 2; 4].values() do
      _reject(h, p, _CoordPrepare(7, 1, n), p.confirmed, p.vote, position)?
    end
    _reject(h, p, _CoordPrepare(7, 2, 3), p.confirmed, p.vote, inconsistent)?
    _reject(h, p, _CoordPrepare(8, 1, 3), p.confirmed, p.vote, invalid)?
    let stale = _WorkerDecision.genesis(b, 6)
    let prior = _LedgerFixture.first(b)
    let decision = _WorkerDecision.checkpoint(b, 7, prior)
    _reject(h, p, request, stale, p.vote, inconsistent)?
    let earlier = f.prepared(stale, _first(b, 6))
    _reject(h, p, request, stale, earlier, inconsistent)?
    _reject(h, p, request, decision, p.vote, inconsistent)?
    let pending = _LedgerPrepared(p.receipt)
    for bad in
      [ f.prepared(stale, p.receipt)
        f.prepared(decision, p.receipt)
        f.prepared(p.confirmed, p.receipt, pending)
        f.prepared(p.confirmed, _LedgerFixture.first(b, 7)) ].values()
    do
      _reject(h, p, request, p.confirmed, bad, inconsistent)?
    end
    let other = _TestWorkerFixture.other()
    for wrong in
      [ _LedgerBinding(other, b.lineage, b.stream, b.schema)?
        _LedgerBinding(b.receiver, other, b.stream, b.schema)?
        _LedgerBinding(b.receiver, b.lineage, "other", b.schema)?
        _LedgerBinding(b.receiver, b.lineage, b.stream, "other")? ].values()
    do
      let d = _WorkerDecision.genesis(wrong, 7)
      let vote = _first(wrong, 7)
      _reject(h, p, request, d, f.prepared(d, vote), inconsistent)?
      _reject(
        h,
        p,
        request,
        p.confirmed,
        f.prepared(p.confirmed, vote),
        inconsistent)?
    end
    let last = U64.max_value()
    let final_session = _WorkerDecision.genesis(b, last)
    h.assert_false(
      _CommittedImage._agrees_with(
        b, final_session, f.prepared(final_session, _first(b, last)), 3))
    let back = _PairFixture.start(_CutExample(), 3, ["/xy"; "/"])?
    _reject(
      h, back, _CoordPrepare(7, 1, 0), back.confirmed, back.vote, position)?
    h.assert_eq[String](
      "checkpoint / write / wrong worker role",
      _PairImage.prepare(
        p.left,
        p.sender,
        p.confirmed,
        request,
        p.vote,
        p.dest,
        p.right_pause,
        out) as String)
    h.assert_eq[String](
      "checkpoint / write / driver not paused",
      _PairImage.prepare(
        p.right,
        p.receiver,
        p.confirmed,
        request,
        p.vote,
        p.dest,
        p.left_pause,
        out) as String)
    h.assert_eq[String](
      "checkpoint / write / incompatible driver",
      _PairImage.prepare(
        p.right,
        p.receiver,
        p.confirmed,
        request,
        p.vote,
        p.source,
        p.left_pause,
        out) as String)
    h.assert_eq[USize](0, out.writes)
    h.assert_true(p.dest.is_paused(p.right_pause))

  fun _first(b: _LedgerBinding, epoch: U64): _LedgerReceipt =>
    let f = _LedgerFixture
    _LedgerReceipt(b, epoch, 1, 0, f.bytes(0), 3, 3, f.bytes(1))

  fun _reject(
    h: pt.TestHelper,
    p: _PairSample,
    request: _CoordPrepare,
    decision: _WorkerDecision,
    vote: _OutputPrepared,
    reason: String)
    ?
  =>
    let out = _CaptureImage
    h.assert_eq[String](
      reason,
      _PairImage.prepare(
        p.right,
        p.receiver,
        decision,
        request,
        vote,
        p.dest,
        p.right_pause,
        out) as String)
    h.assert_eq[USize](0, out.writes)
    h.assert_true(p.dest.is_paused(p.right_pause))

class \nodoc\ iso _TestPairDecide is pt.UnitTest
  fun name(): String => "committed/coord/image/decide"

  fun apply(h: pt.TestHelper) ? =>
    let p = _PairFixture.counters()?
    let digest = _LedgerFixture.bytes(71)
    let ack = _CoordPrepared(7, 1, digest)
    let invalid = "checkpoint / write / invalid checkpoint metadata"
    for bad in
      [ _CoordPrepared(8, 1, digest); _CoordPrepared(7, 2, digest)
        _CoordPrepared(7, 1, digest.trim(1)) ].values()
    do
      _reject(h, p, p.sender, None, p.request, bad, invalid)?
    end
    for bad in
      [ _CoordPrepare(8, 1, 3); _CoordPrepare(7, 2, 3)
        _CoordPrepare(7, 1, 2); _CoordPrepare(7, 1, 4) ].values()
    do
      _reject(h, p, p.sender, None, bad, ack, invalid)?
    end
    let last = U64.max_value()
    let before = _PairFixture.start(_PairCounters(4), 3, ["a"], last - 1)?
    let saved = before.save(h)?
    (let pair, let meta) = saved.resume(h, before)?
    pair.run("b")? as None
    let final_pair =
      _PairSample(before.left, before.right, pair, last, before.receipt, meta)?
    _reject(
      h,
      final_pair,
      final_pair.sender,
      meta,
      final_pair.request,
      _CoordPrepared(last, 2, digest),
      invalid)?
    _reject(
      h,
      p,
      p.sender,
      _ImageMeta(2, 1, 6, digest),
      _CoordPrepare(7, 3, 3),
      _CoordPrepared(7, 3, digest),
      invalid)?
    let second = _CoordPrepare(7, 2, 3)
    let next = _CoordPrepared(7, 2, digest)
    for prior in
      [ as (_ImageMeta | None): None; _ImageMeta(1, 3, 7, digest)
        _ImageMeta(1, 4, 7, digest); _ImageMeta(1, 2, 8, digest)
        _ImageMeta(1, 2, 7, []); _ImageMeta(U64.max_value(), 2, 6, digest)
        _ImageMeta(2, 2, 6, digest) ].values()
    do
      _reject(h, p, p.sender, prior, second, next, invalid)?
    end
    for bad in
      [ _PairFixture.epoch(p.left, 7 where floor = 6)
        _PairFixture.epoch(p.left, 8); p.receiver
        _EpochRecord(
          p.left.role,
          p.sender.cluster_id,
          7,
          7,
          p.right.spec_digest) ].values()
    do
      _reject(h, p, bad, None, p.request, ack, invalid)?
    end
    _reject(
      h,
      p,
      _PairFixture.epoch(p.left, 8),
      None,
      _CoordPrepare(8, 1, 3),
      _CoordPrepared(8, 1, digest),
      "checkpoint / write / incompatible checkpoint epoch")?
    let out = _CaptureImage
    h.assert_eq[String](
      "checkpoint / write / wrong worker role",
      _PairImage.decide(
        p.right, p.receiver, None, p.request, ack, p.source, p.left_pause, out)
        as String)
    h.assert_eq[String](
      "checkpoint / write / driver not paused",
      _PairImage.decide(
        p.left, p.sender, None, p.request, ack, p.source, p.right_pause, out)
        as String)
    h.assert_eq[USize](0, out.writes)
    h.assert_true(p.source.is_paused(p.left_pause))

  fun _reject(
    h: pt.TestHelper,
    p: _PairSample,
    saved: _EpochRecord,
    prior: (_ImageMeta | None),
    request: _CoordPrepare,
    prepared: _CoordPrepared,
    reason: String)
    ?
  =>
    let out = _CaptureImage
    h.assert_eq[String](
      reason,
      _PairImage.decide(
        p.left, saved, prior, request, prepared, p.source, p.left_pause, out)
        as String)
    h.assert_eq[USize](0, out.writes)
    h.assert_true(p.source.is_paused(p.left_pause))
