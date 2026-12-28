use pt = "pony_test"

class \nodoc\ iso _TestPairEpoch is pt.UnitTest
  fun name(): String => "committed/coord/store/epoch"

  fun apply(h: pt.TestHelper) ? =>
    for role in [_CoordConnectorRole; _CoordListenerRole].values() do
      let p = _TestPairFiles(role)?
      let id = _TestWorkerFixture.id()
      let data = p.bytes(id)?
      h.assert_eq[USize](102, data.size())
      let raw = "FZEP\x01"
      let digest = p.spec.spec_digest
      let active = p.bytes(id, 1 where magic = raw)?
      let ok = _EpochFile.decode(active, role, digest) as _EpochRecord
      h.assert_eq[U64](1, ok.epoch)
      h.assert_array_eq[U8](active, _EpochFile.encode(ok) as _Bytes)
      let unused = p.bytes(id where magic = raw)?
      _EpochFile.decode(unused, role, digest) as String
      _EpochFile.decode(p.bytes(id, 1)?, role, digest) as String
      let alt = _PairContract(_TestDeclaration(), role where revision = "2")?
      let corrupt = _Join([data.trim(0, 101); [data(101)? xor 1]])
      let zero: _Bytes = recover val Array[U8].init(0, 16) end
      let cases: Array[_Bytes] val =
        [ unused; p.bytes(id where magic = "FZPE\x02")?
          p.bytes(id where code = 3 - p.tag_byte)?
          p.bytes(id where code = 0)?; p.bytes(id where job = alt)?
          p.bytes(id, 1)?; p.bytes(id, 0, 1)?; p.bytes(zero)?
          corrupt; data.trim(0, 101); _Join([data; "x"]) ]
      for mask in [as USize: 10; 11].values() do
        let root = _ReceiverFixture.root(h)?
        for (i, bad) in cases.pairs() do
          let d = _SubDir(h, root, i.string())?
          p.seed(d, bad, mask)?
          let trace = _LedgerTrace
          p.init(d, id, trace) as String
          h.assert_eq[USize](0, trace.generated)
          p.verify(d, bad, mask)?
        end
        if role is _CoordListenerRole then
          let d = _SubDir(h, root, "wrong-id")?
          p.seed(d, data, mask)?
          h.assert_eq[String](
            "checkpoint / storage / cluster ID mismatch",
            p.init(d, _TestWorkerFixture.other()) as String)
          p.verify(d, data, mask)?
          h.assert_array_eq[U8](id, p.init(d, id) as _Bytes)
          p.verify(d, data)?
        end
      end
    end
