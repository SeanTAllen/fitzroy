use files = "files"
use pt = "pony_test"

class \nodoc\ iso _TestPairOpenInventory is pt.UnitTest
  fun name(): String => "committed/coord/open/inventory"

  fun apply(h: pt.TestHelper) ? =>
    let first = _PairFixture.counters()?
    let one = first.save(h)?
    (let pair, let meta) = one.resume(h, first)?
    pair.run("a")? as None
    let second =
      _PairSample(first.left, first.right, pair, 8, first.receipt, meta)?
    let two = second.save(h)?
    for spec in [first.left; first.right].values() do
      let listener = spec.role is _CoordListenerRole
      let file = if listener then one.listener else one.connector end
      for ep in [as U64: 0; 8].values() do
        var mask: USize = 0
        while mask < 16 do
          let d = _TestPairDisk(h, spec, ep)?
          let current = (mask and 1) != 0
          let prepared = (mask and 2) != 0
          let pending = (mask and 4) != 0
          if current then
            d.add("pair.current", file)?
          end
          if prepared then
            let next = if current then two.listener else one.listener end
            d.add("pair.prepared", next)?
          end
          if pending then
            d.add("pair.pending", "torn".array())?
          end
          if (mask and 8) != 0 then
            d.add("pair.tmp", "torn".array())?
          end
          let valid =
            match mask
            | 0 | 8 => true
            | 1 | 4 | 5 | 9 => ep > 0
            | 2 | 3 | 10 | 11 => listener and (ep > 0)
            else false
            end
          if valid then
            let store = d.run()? as _VerifiedPairStore
            h.assert_eq[Bool](current, store.current isnt None)
            h.assert_eq[Bool](prepared, store.prepared isnt None)
            h.assert_eq[Bool](pending, store.pending)
            store.dispose()
            d.released(h)?
          else
            let reason =
              match mask
              | 1 | 4 | 5 | 9 => "image before first session"
              | 2 | 3 | 10 | 11 =>
                if listener then "image before first session"
                else "incompatible directory"
                end
              else "incompatible directory"
              end
            h.assert_eq[String](
              "checkpoint / storage / " + reason, d.open() as String)
            d.released(h)?
          end
          mask = mask + 1
        end
      end
      _extra(h, spec)?
    end

  fun _extra(h: pt.TestHelper, spec: _CommittedCoordSpec) ? =>
    let f = _TestWorkerFixture
    for n in [as USize: 0; 102; 103].values() do
      let d = _TestPairDisk(h, spec)?
      d.add("pair.tmp", _LedgerFixture.bytes(1, n))?
      if n == 103 then d.reject(h)?
      else
        (d.run()? as _VerifiedPairStore).dispose()
        d.released(h)?
      end
    end
    for entry in
      [ "pair.connector.init"; "pair.listener.init"; "other"; "output.pending"
        "receiver"; "lock" ].values()
    do
      let d = _TestPairDisk(h, spec)?
      d .> add(entry, [])?.reject(h)?
    end
    for file in
      ["pair.current"; "pair.prepared"; "pair.pending"; "pair.tmp"].values()
    do
      let d = _TestPairDisk(h, spec)?
      let path = f.file(d.dir, file)?
      h.assert_true(path.mkdir())
      d.open() as String
      h.assert_true(files.FileInfo(path)?.directory)
      h.assert_true(path.remove())
      d.released(h)?
    end
    for file in ["pair.lock"; "pair.epoch"].values() do
      let d = _TestPairDisk(h, spec)?
      let path = f.file(d.dir, file)?
      h.assert_true(path.remove())
      d.open() as String
      h.assert_false(path.exists())
      h.assert_true(path.mkdir())
      d.open() as String
      h.assert_true(files.FileInfo(path)?.directory)
    end
