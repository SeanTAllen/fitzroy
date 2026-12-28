use pt = "pony_test"

class \nodoc\ iso _TestPairOpen is pt.UnitTest
  fun name(): String => "committed/coord/open/identity"

  fun apply(h: pt.TestHelper) ? =>
    let f = _TestWorkerFixture
    let id = f.id()
    for role in [_CoordConnectorRole; _CoordListenerRole].values() do
      let p = _TestPairFiles(role)?
      let other = _PairContract(_TestDeclaration(), role where revision = "2")?
      for ep in [as U64: 0; 7; U64.max_value() - 1].values() do
        let d = _TestPairDisk(h, p.spec, ep)?
        let store = d.run()? as _VerifiedPairStore
        if ep == 0 then
          h.assert_array_eq[U8](id, (store.epoch as _UnusedPair).cluster_id)
        else
          let active = store.epoch as _EpochRecord
          h.assert_array_eq[U8](id, active.cluster_id)
          h.assert_eq[U64](ep, active.epoch)
          h.assert_true(active.valid_for(role, p.spec.spec_digest))
        end
        h.assert_is[_CommittedCoordSpec](p.spec, store.spec)
        h.assert_true(store.current is None)
        h.assert_true(store.prepared is None)
        h.assert_false(store.pending)
        h.assert_true(d.open() is _StoreLocked)
        d.open(where entries = 0) as String
        d.open(where bytes = 0) as String
        d.open(where id = []) as String
        d.open(where id = _LedgerFixture.bytes(0, 16)) as String
        store.dispose()
        d.released(h)?
        d.reject(h, f.other())?
        let data = p.bytes(id, ep)?
        for bad in
          [ p.bytes(id, ep where magic = "FZEP\x01")?
            p.bytes(id, ep where code = 3 - p.tag_byte)?
            p.bytes(id, ep where job = other)?
            p.bytes(id, ep, ep + 1)?
            _Join([data.trim(0, 101); [data(101)? xor 1]]) ].values()
        do
          _TestPairDisk(h, p.spec where record = bad)?.reject(h)?
        end
      end
      _TestPairDisk(h, p.spec, U64.max_value())?.reject(h)?
    end
    let listener = _TestPairFiles(_CoordListenerRole)?
    _TestPairDisk(h, listener.spec, 7, 1)?.reject(h)?
    let sample = _PairFixture.counters()?
    let saved = sample.save(h)?
    for spec in [sample.left; sample.right].values() do
      let next =
        if spec is sample.left then saved.connector else saved.listener end
      _TestPairDisk(h, spec, 6 where current = next)?.reject(h)?
      let p = _TestPairFiles(spec.role)?
      let minimum: U64 = if spec is sample.left then 7 else 0 end
      let record = p.bytes(f.other(), 7, minimum where job = spec)?
      for prepared in [false; true].values() do
        if prepared and (spec is sample.left) then continue end
        let d =
          if prepared then
            _TestPairDisk(h, spec where prepared = next, record = record)?
          else
            _TestPairDisk(h, spec where current = next, record = record)?
          end
        d.reject(h, f.other())?
      end
    end
    for floor in [as U64: 6; 7; 8; 9].values() do
      let d = _TestPairDisk(h, sample.left, 9, floor, saved.connector)?
      if floor == 6 then
        d.reject(h)?
      else
        let store = d.run()? as _VerifiedPairStore
        let proof = store.current as _PairProof
        let meta = proof.header as _ImageMeta
        h.assert_eq[U64](floor, (store.epoch as _EpochRecord).min_peer_epoch)
        h.assert_eq[U64](7, meta.commit_epoch)
        h.assert_eq[U64](1, meta.cp_id)
        h.assert_eq[U64](3, meta.position)
        h.assert_array_eq[U8](saved.digest, meta.peer_digest)
        h.assert_array_eq[U8](_PairBytes.digest(saved.connector), proof.digest)
        store.dispose()
        d.released(h)?
        d.add("pair.pending", "partial".array())?
        if floor < 9 then d.reject(h)?
        else (d.run()? as _VerifiedPairStore).dispose()
        end
      end
    end
