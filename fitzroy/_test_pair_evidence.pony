use pt = "pony_test"

class \nodoc\ iso _TestPairEvidence is pt.UnitTest
  fun name(): String => "committed/coord/image/evidence"

  fun apply(h: pt.TestHelper) ? =>
    let sample = _PairFixture.start(_PairCounters(), 3, ["a"])?
    let saved = sample.save(h)?
    let f = _PairBytes
    let left = sample.left
    let right = sample.right
    let decision = f.decision(sample, saved.connector)?
    let r = sample.receipt
    let other =
      _LedgerReceipt(
        r.binding, 7, 1, 0, r.previous, 1, 1, _LedgerFixture.bytes(3))
    let alternate = f.listener(right, other)?
    let proof = f.connector(left, f.digest(alternate))?
    let changed = f.decision(sample, proof)?
    _read(h, sample, decision, saved.listener, r)?
    _read(h, sample, changed, alternate, other)?
    let reason = "checkpoint / read / digest mismatch"
    for (d, wrong) in
      [(decision, alternate); (changed, saved.listener)].values()
    do
      let read =
        _PairImage.restore_listener(
          right, sample.receiver, 8, d, _ReadImage(wrong)) as _CommittedRestore
      h.assert_eq[String](reason, read.step() as String)
      h.assert_eq[String](reason, read.step() as String)
    end

    // The acknowledgment identifies a checkpoint but carries no position.
    // Recovery must detect a listener image from a different barrier.
    let longer = _PairFixture.start(_PairCounters(), 3, ["a"; "b"])?
    let out = _CaptureImage
    _FinishSnap(h, longer.decide(out, saved.digest) as _Snapshot)?
    let later = f.decision(longer, out.data())?
    _reject(h, sample, later, saved.listener, f.mismatch())?
    let full = longer.save(h)?
    let exact = f.decision(longer, full.connector)?
    _read(h, longer, exact, full.listener, longer.receipt)?
    for image in
      [ f.connector(left, full.digest, 2, 2)?
        f.connector(left, full.digest, 2, 1, 6)? ].values()
    do
      let wrong = f.decision(longer, image)?
      _reject(h, longer, wrong, full.listener, f.mismatch())?
    end
    let old = f.decision(sample, saved.connector, 9)?
    _reject(h, sample, old, saved.listener, f.mismatch())?
    let cluster = _TestWorkerFixture.other()
    let foreign = _PairDecision._create(cluster, 8, decision.meta)
    _reject(h, sample, foreign, saved.listener, f.mismatch())?

    let zero = _LedgerFixture.bytes(0)
    let prior = _LedgerFixture.bytes(5)
    for bad in
      [ _LedgerReceipt(r.binding, 6, 1, 0, zero, 1, 1, r.digest)
        _LedgerReceipt(r.binding, 7, 1, 0, zero, 2, 1, r.digest)
        _LedgerReceipt(r.binding, 7, 1, 0, prior, 1, 1, r.digest)
        _LedgerReceipt(r.binding, 7, 2, 1, prior, 2, 1, r.digest) ].values()
    do
      let listener = f.listener(right, bad)?
      let connector = f.connector(left, f.digest(listener))?
      _reject(
        h, sample, f.decision(sample, connector)?, listener, f.invalid())?
    end

    let earlier = _PairFixture.epoch(left, 8 where floor = 7)
    let job =
      _PairImage.restore_connector(
        left, earlier, 9, _ReadImage(saved.connector))
        as _PairConnectorRestore
    job.step() as (_Driver iso^, _PairDecision)
    for ep in
      [ _PairFixture.epoch(left, 8 where floor = 6)
        _PairFixture.epoch(left, 6) ].values()
    do
      h.assert_eq[String](
        f.invalid(),
        _PairImage.restore_connector(left, ep, 9, _ReadImage(saved.connector))
          as String)
    end
    for bad in
      [ sample.receiver; _PairFixture.epoch(left, 0)
        _PairFixture.epoch(left, 8); _PairFixture.epoch(left, 9)
        _PairFixture.epoch(left, 7 where floor = 8)
        _EpochRecord(
          left.role,
          sample.sender.cluster_id,
          7,
          7,
          right.spec_digest) ].values()
    do
      h.assert_eq[String](
        "checkpoint / read / invalid epoch",
        _PairImage.restore_connector(left, bad, 8, _ReadImage(saved.connector))
          as String)
    end

  fun _read(
    h: pt.TestHelper,
    sample: _PairSample,
    d: _PairDecision,
    data: _Bytes,
    expected: _LedgerReceipt)
    ?
  =>
    let job =
      _PairImage.restore_listener(
        sample.right, sample.receiver, 8, d, _ReadImage(data))
        as _CommittedRestore
    (_, let got) = job.step() as (_Driver iso^, _LedgerReceipt)
    h.assert_true(got.matches(expected))

  fun _reject(
    h: pt.TestHelper,
    sample: _PairSample,
    d: _PairDecision,
    data: _Bytes,
    expected: String)
    ?
  =>
    h.assert_eq[String](
      expected,
      _PairImage.restore_listener(
        sample.right, sample.receiver, 8, d, _ReadImage(data)) as String)
