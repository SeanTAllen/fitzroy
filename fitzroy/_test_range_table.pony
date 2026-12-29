use buffered = "buffered"
use c = "collections"
use d = "../examples/multi_partition_detector"

class \nodoc\ _TestRangeTable
  let side: U8
  let loaded_at: U64
  let _table: _Table = _TransferBatch.table()
  let _latest: c.Map[String, U64] = c.Map[String, U64]
  var total: U64 = 0

  new create(side': U8) =>
    side = side'
    loaded_at = 0

  fun size(): USize => _latest.size()

  fun ref drive(tagged: d.Tagged, key: String, id: U64) ? =>
    let prior = try _latest(key)? else U64(0) end
    if tagged.reading.number != (prior +? 1) then error end
    _table(tagged, id) as _SinkBuffers
    _latest(key) = tagged.reading.number
    total = total +? 1

  fun save(store: _RangeStore, pair: _RangePair): _Bytes ? =>
    let w: buffered.Writer = buffered.Writer
    w.write(pair.header(side))
    w.u32_be(size().u32())
    let entries = _table.entries() as _SlotEntries
    var n: USize = 0
    repeat
      (let key, let chunks, let status) = entries.next()
      if status is _SlotEnd then break end
      if status isnt None then error end
      let data = _Join(chunks)
      if (_Placement(key)? != (side == 1)) or
        (_TransferBatch.history(key, data)? != _latest(key)?)
      then
        error
      end
      _TransferBatch.put(w, key)
      _TransferBatch.put(w, data)
      n = n + 1
    until false end
    if n != size() then error end
    store.image(pair.leaf(side), _Join(w.done()))?

  new load(
    env: Env,
    store: _RangeStore,
    m: _RangeManifest,
    side': U8)
    ?
  =>
    side = side'
    loaded_at = m.pair.pos
    let data = store.read(m.pair.leaf(side), 3 * 1024 * 1024)?
    let expected = if side == 0 then m.left else m.right end
    if not _DigestBytes.equal(_RangeHash(data)?, expected) then error end
    let r: buffered.Reader = buffered.Reader
    r.append(data)
    let header = m.pair.header(side)
    if not _DigestBytes.equal(header, r.block(header.size())?) then error end
    let n = r.u32_be()?.usize()
    if n > 4096 then error end
    var i: USize = 0
    while i < n do
      let key = _TransferBatch.read_key(r)?
      let state = _TransferBatch.read(r, 288)?
      if _Placement(key)? != (side == 1) then error end
      let latest = _TransferBatch.history(key, state)?
      if _table.load(key, state) isnt None then error end
      _latest(key) = latest
      total = total +? latest
      i = i + 1
    end
    if (r.size() != 0) or (size() != n) then error end
    env.out.print("load " + side.string() + " " + m.pair.pos.string())

  fun matches(other: _TestRangeTable box): Bool =>
    if size() != other.size() then return false end
    for (key, latest) in _latest.pairs() do
      try
        if other._latest(key)? != latest then return false end
      else return false
      end
    end
    true
