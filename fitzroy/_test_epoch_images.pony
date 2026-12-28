use pt = "pony_test"

class \nodoc\ iso _TestEpochImages is pt.UnitTest
  fun name(): String => "committed/coord/epoch/images"

  fun apply(h: pt.TestHelper) ? =>
    let first = _PairFixture.counters()?
    let one = first.save(h)?
    (let pair, let meta) = one.resume(h, first)?
    pair.run("a")? as None
    let second =
      _PairSample(first.left, first.right, pair, 8, first.receipt, meta)?
    let two = second.save(h)?
    let empty = _TestPairDisk(h, first.left)?
    let only = _TestPairDisk(h, first.right where prepared = one.listener)?
    empty.add("pair.pending", "torn".array())?
    let discarded = _TestEpoch.run(h, empty, only, 8, 7)?
    h.assert_true(discarded.action is _ActionDiscardPreparedAndFresh)
    _TestEpoch.file(h, only, "pair.prepared", one.listener)?

    let a = _TestPairDisk(h, first.left where current = one.connector)?
    let b = _TestPairDisk(h, first.right where current = one.listener)?
    b.add("pair.pending", "torn".array())?
    let restored = _TestEpoch.run(h, a, b, 8, 7)?
    let cur = restored.action as _ActionRestoreCurrent
    h.assert_eq[U64](1, cur.cp_id)
    h.assert_eq[U64](first.receipt.position, cur.position)
    h.assert_eq[U64](7, cur.commit_epoch)
    h.assert_array_eq[U8](one.digest, cur.expected_listener_digest)
    _TestEpoch.file(h, a, "pair.current", one.connector)?
    _TestEpoch.file(h, b, "pair.current", one.listener)?
    a.add("pair.pending", "torn".array())?
    b.add("pair.prepared", two.listener)?
    let extra = _TestEpoch.run(h, a, b, 9, 8)?
    let keep = extra.action as _ActionDiscardPreparedAndRestoreCurrent
    h.assert_eq[U64](1, keep.cp_id)
    h.assert_eq[U64](first.receipt.position, keep.position)
    h.assert_eq[U64](7, keep.commit_epoch)
    h.assert_array_eq[U8](one.digest, keep.expected_listener_digest)
    _TestEpoch.file(h, a, "pair.current", one.connector)?
    _TestEpoch.file(h, b, "pair.current", one.listener)?
    _TestEpoch.file(h, b, "pair.prepared", two.listener)?
    _roll(h, first, one, None)?
    _roll(h, second, two, one.listener)?
    _reject(h, first, one)?

  fun _roll(
    h: pt.TestHelper,
    sample: _PairSample,
    files: _SavedPair,
    prior: (_Bytes | None))
    ?
  =>
    let ep = sample.sender.epoch
    let c = _TestPairDisk(h, sample.left, ep where current = files.connector)?
    let l = _TestPairDisk(h, sample.right, ep, None, prior, files.listener)?
    let msg = _TestEpoch.run(h, c, l, ep + 1, ep)?
    let roll = msg.action as _ActionRollForwardPrepared
    h.assert_eq[U64](sample.receipt.cp_id, roll.cp_id)
    h.assert_eq[U64](sample.receipt.position, roll.position)
    h.assert_eq[U64](ep, roll.commit_epoch)
    h.assert_array_eq[U8](files.digest, roll.expected_listener_digest)
    _TestEpoch.file(h, c, "pair.current", files.connector)?
    _TestEpoch.file(h, l, "pair.current", prior)?
    _TestEpoch.file(h, l, "pair.prepared", files.listener)?

  fun _reject(h: pt.TestHelper, first: _PairSample, one: _SavedPair) ? =>
    let scratch = "torn".array()
    let c = _TestPairDisk(h, first.left)?
    c.add("pair.pending", scratch)?
    let l = _TestPairDisk(h, first.right)?
    _TestEpoch.reject(h, c, l)?
    l.add("pair.pending", scratch)?
    _TestEpoch.reject(h, c, l)?
    let saved = _TestPairDisk(h, first.left where current = one.connector)?
    saved.add("pair.pending", scratch)?
    let prep = _TestPairDisk(h, first.right where prepared = one.listener)?
    _TestEpoch.reject(h, saved, prep)?
    let old = _TestPairDisk(h, first.right, 8 where prepared = one.listener)?
    let later = _TestPairDisk(h, first.left, 8)?
    later.add("pair.pending", scratch)?
    _TestEpoch.reject(h, later, old)?
    let unconfirmed = _TestPairDisk(h, first.left, 8, 6)?
    _TestEpoch.reject(h, unconfirmed, l)?
