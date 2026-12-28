use files = "files"
use pt = "pony_test"

class \nodoc\ iso _TestPairInit is pt.UnitTest
  fun name(): String => "committed/coord/store/init"

  fun apply(h: pt.TestHelper) ? =>
    let f = _TestWorkerFixture
    let left = _TestPairFiles(_CoordConnectorRole)?
    let right = _TestPairFiles(_CoordListenerRole)?
    let root = _ReceiverFixture.root(h)?
    let fresh = _SubDir(h, root, "default")?
    let generated =
      _PairStorage.init_connector(fresh, left.spec.identity) as _Bytes
    h.assert_true(_ClusterIdBytes.valid(generated))
    left.verify(fresh, left.bytes(generated)?)?
    let unused = _FixedClusterGen([], true)
    h.assert_array_eq[U8](
      generated,
      _PairStorage.init_connector(fresh, left.spec.identity, unused) as _Bytes)
    left.verify(fresh, left.bytes(generated)?)?
    let ids: Array[_Bytes] val =
      [ f.id()
        recover val Array[U8].init(0, 15) .> push(1) end
        recover val Array[U8].init(0, 15) .> unshift(1) end ]
    for (i, id) in ids.pairs() do
      let a = _SubDir(h, root, "left" + i.string())?
      let b = _SubDir(h, root, "right" + i.string())?
      let actual = left.init(a, id) as _Bytes
      h.assert_array_eq[U8](id, actual)
      h.assert_array_eq[U8](id, right.init(b, actual) as _Bytes)
      let fail = _FixedClusterGen([], true)
      h.assert_array_eq[U8](
        id, _PairStorage.init_connector(a, left.spec.identity, fail) as _Bytes)
      _retry(h, left, a, id)?
      _retry(h, right, b, id)?
    end
    for p in [left; right].values() do
      let d = _SubDir(h, root, p.tag_byte.string())?
      let swapped = _PairContract(_TestDeclaration(), p.other)?
      h.assert_eq[String](
        "checkpoint / storage / wrong worker role",
        p.init(d, f.id() where job = swapped) as String)
      p.verify(d, [], 0)?
      if p.role is _CoordConnectorRole then
        let fail = _FixedClusterGen([], true)
        _PairStorage.init_connector(d, p.spec.identity, fail) as String
        p.verify(d, [], 3)?
      end
      for bad in
        [ as _Bytes: f.id().trim(1); _Join([f.id(); "x"])
          recover val Array[U8].init(0, 16) end ].values()
      do
        h.assert_eq[String](
          "checkpoint / storage / invalid cluster ID",
          p.init(d, bad) as String)
        p.verify(d, [], if p.role is _CoordConnectorRole then 3 else 0 end)?
      end
      h.assert_array_eq[U8](f.id(), p.init(d, f.id()) as _Bytes)
      p.verify(d, p.bytes(f.id())?)?
      _wire(h, p)?
    end

  fun _retry(
    h: pt.TestHelper,
    p: _TestPairFiles,
    d: files.FilePath,
    id: _Bytes)
    ?
  =>
    let make = _TestDeclaration
    let moved =
      _PairContract(
        make(where host = "::1"),
        p.role
        where every = 9, port = 1000)?
    h.assert_array_eq[U8](id, p.init(d, id where job = moved) as _Bytes)
    let opened = _PairStorage.open(d, moved, id) as _OpeningPair
    let store = opened.step() as _VerifiedPairStore
    store.dispose()
    h.assert_array_eq[U8](id, (store.epoch as _UnusedPair).cluster_id)
    let changed = _ReceiverHex(_ReceiverFixture.other())
    for job in
      [ _PairContract(make(), p.role where revision = "2")?
        _PairContract(make(consume changed), p.role)?
        _PairContract(make(where schema = "other"), p.role)?
        _PairContract(make(), p.other)? ].values()
    do
      let wrong = _TestPairFiles(job.role)?
      wrong.init(d, id where job = job) as String
      p.verify(d, p.bytes(id)?)?
    end

  fun _wire(h: pt.TestHelper, p: _TestPairFiles) ? =>
    let f = _TestWorkerFixture
    let src = ReplaySourceConfig[U8](_CutByte, "127.0.0.1", 0, "s")
    let pipe = Fitzroy.replay_source[U8]("Input", src)
    let app =
      Fitzroy.to_committed_sink[U8](pipe, _CutFinal, _TestDeclaration.id())
    let a = _Registrations.push(_Registered[U8](_CutWire))
    let b = _Registrations.push(_Registered[U8](_Sample[U8]("alt", 0)))
    let x = _PairContract(app, p.role, 0 where codecs = a)?
    let y = _PairContract(app, p.role, 0 where codecs = b)?
    h.assert_ne[String](x.wire_description, y.wire_description)
    let d = _ReceiverFixture.root(h)?
    p.init(d, f.id() where job = x) as _Bytes
    h.assert_array_eq[U8](f.id(), p.init(d, f.id() where job = y) as _Bytes)
    p.verify(d, p.bytes(f.id() where job = x)?)?
