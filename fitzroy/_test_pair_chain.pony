use pt = "pony_test"

class \nodoc\ iso _TestPairChain is pt.UnitTest
  fun name(): String => "committed/coord/open/chain"

  fun apply(h: pt.TestHelper) ? =>
    let sample = _PairFixture.start(_PairCounters(), 3, ["a"])?
    let p = sample.right
    let f = _LedgerFixture
    let b = sample.receipt.binding
    let head = _LedgerReceipt(b, 6, 2, 1, f.bytes(1), 4, 3, f.bytes(2))
    let next = _LedgerReceipt(b, 7, 3, 4, head.digest, 6, 0, f.bytes(3))
    let data = _image(p, head)?
    let prep = _image(p, next)?
    let d = _TestPairDisk(h, p where current = data, prepared = prep)?
    let store = d.run()? as _VerifiedPairStore
    _check(h, store.current, head, data)?
    _check(h, store.prepared, next, prep)?
    store.dispose()
    d.released(h)?
    let current = _TestPairDisk(h, p, 6 where current = data)?
    (current.run()? as _VerifiedPairStore).dispose()
    current.released(h)?
    _TestPairDisk(h, p, 6 where current = data, prepared = prep)?.reject(h)?
    _TestPairDisk(h, p where prepared = data)?.reject(h)?
    let wrong = _PairBytes.digest(data)
    for bad in
      [ _LedgerReceipt(b, 7, 3, 4, wrong, 6, 0, next.digest)
        _LedgerReceipt(b, 7, 3, 3, head.digest, 6, 0, next.digest)
        _LedgerReceipt(b, 5, 3, 4, head.digest, 6, 0, next.digest)
        _LedgerReceipt(b, 7, 4, 4, head.digest, 6, 0, next.digest) ].values()
    do
      h.assert_true(bad.valid())
      let test =
        _TestPairDisk(h, p where current = data, prepared = _image(p, bad)?)?
      h.assert_eq[String](
        "checkpoint / storage / inconsistent prepared receipt",
        test.run()? as String)
      test.released(h)?
    end
    let original = sample.save(h)?
    _damage(h, sample.left, original.connector, 1)?
    _damage(h, p, data, 5)?
    _damage(h, p, prep, 5, data)?
    _filtered(h)?

  fun _image(spec: _CommittedCoordSpec, r: _LedgerReceipt): _Bytes ? =>
    _PairBytes.listener(spec, r, r.position, r.cp_id, r.epoch)?

  fun _check(
    h: pt.TestHelper,
    evidence: (_PairProof | None),
    r: _LedgerReceipt,
    data: _Bytes)
    ?
  =>
    let proof = evidence as _PairProof
    h.assert_true(r.matches(proof.header as _LedgerReceipt))
    h.assert_array_eq[U8](_PairBytes.digest(data), proof.digest)

  fun _damage(
    h: pt.TestHelper,
    spec: _CommittedCoordSpec,
    image: _Bytes,
    key: USize,
    current: (_Bytes | None) = None)
    ?
  =>
    // Shorten the final counter to seven bytes and repair its length and
    // trailer. The state codec must still reject it.
    let n = image.size()
    let value = n - 40
    let short =
      _Join(
        [ image.trim(0, value - key - 4); [0; 0; 0; 7]
          image.trim(value - key, value + 7) ])
    let semantic = _TestCommittedFixture.checksum(short)?
    let truncated = image.trim(0, n - 1)
    let damaged = _Join([truncated; [image(n - 1)? xor 1]])
    for bad in [semantic; truncated; damaged; _Join([image; "!"])].values() do
      let d =
        match current
        | let data: _Bytes =>
          _TestPairDisk(h, spec where current = data, prepared = bad)?
        else _TestPairDisk(h, spec where current = bad)?
        end
      let reason = d.run()? as String
      if bad is semantic then
        h.assert_true(reason.contains("state decode failed"), reason)
      end
      d.released(h)?
    end

  fun _filtered(h: pt.TestHelper) ? =>
    let first = _PairFixture.start(_CutExample(), 3, _CutExample.inputs())?
    let base = first.save(h)?
    (let run, let meta) = base.resume(h, first)?
    run.run("/")? as None
    let last =
      _PairSample(first.left, first.right, run, 8, first.receipt, meta)?
    let after = last.save(h)?
    h.assert_eq[U64](0, last.right_pause.position)
    let d =
      _TestPairDisk(
        h, first.right, 8 where current = base.listener,
        prepared = after.listener)?
    let store = d.run()? as _VerifiedPairStore
    _check(h, store.current, first.receipt, base.listener)?
    _check(h, store.prepared, last.receipt, after.listener)?
    store.dispose()
    d.released(h)?
