use buffered = "buffered"
use d = "../examples/multi_partition_detector"

class \nodoc\ val _RangeStats
  let keys: USize
  let total: U64

  new val create(keys': USize, total': U64) =>
    keys = keys'
    total = total'

  fun write(w: buffered.Writer) =>
    w.u32_be(keys.u32())
    w.u64_be(total)

  fun check(other: _RangeStats) ? =>
    if (keys != other.keys) or (total != other.total) then error end

  fun combined(other: _RangeStats, position: U64) ? =>
    if ((keys + other.keys) > 4096) or ((total +? other.total) != position) then
      error
    end

class \nodoc\ val _WorkId
  let session: _Bytes
  let attempt: _Bytes
  let first: U64
  let last: U64
  let count: USize

  new val create(
    session': _Bytes,
    attempt': _Bytes,
    first': U64,
    last': U64,
    count': USize)
  =>
    session = session'
    attempt = attempt'
    first = first'
    last = last'
    count = count'

  fun write(w: buffered.Writer, kind: U8, fault: String = "") =>
    w.u8(1)
    w.u8(kind)
    w.write(if fault == "session" then attempt else session end)
    w.u8(if fault == "epoch" then 0 else 1 end)
    w.write(if fault == "attempt" then session else attempt end)
    w.u64_be(if fault == "stale-second" then first - 1 else first end)
    w.u64_be(if fault == "wrong-start" then last - 1 else last end)
    w.u32_be(count.u32())

  fun check(r: buffered.Reader, kind: U8) ? =>
    if (r.u8()? != 1) or (r.u8()? != kind) or
      (not _DigestBytes.equal(r.block(16)?, session)) or (r.u8()? != 1) or
      (not _DigestBytes.equal(r.block(16)?, attempt)) or
      (r.u64_be()? != first) or (r.u64_be()? != last) or
      (r.u32_be()?.usize() != count)
    then
      error
    end

primitive \nodoc\ _Install
  fun proof(session: _Bytes, m: _RangeManifest, cuts: _LiveCuts): _Bytes ? =>
    if not (((m.epoch == 0) and (m.pair.pos == cuts.grow)) or
      ((m.epoch == 1) and (m.pair.pos < cuts.shrink)))
    then
      error
    end
    let w: buffered.Writer = buffered.Writer
    w.u8(1)
    w.u8(0)
    w.write(session)
    w.u8(m.epoch)
    w.u8(1)
    w.write(_RangeHash(m.encode(cuts)?)?)
    w.write(m.pair.header(1))
    w.write(m.right)
    _Join(w.done())

class \nodoc\ _LiveBatch
  let identity: _WorkId
  let pair: _RangePair
  let left: _RangeStats
  let right: _RangeStats
  let work: _Bytes
  let _jobs: Array[(U64, d.Tagged, String, Bool)] =
    Array[(U64, d.Tagged, String, Bool)]
  let _ids: Array[U64] = Array[U64]
  let _out: Array[_Bytes] = Array[_Bytes]
  var left_digest: _Bytes = []
  var right_digest: _Bytes = []

  new create(
    session: _Bytes,
    store: _RangeStore,
    start: U64,
    target: U64,
    bodies: Array[_Bytes] val,
    local_summary: _RangeStats,
    moving: _RangeStats,
    split: Bool)
    ?
  =>
    pair = _RangePair(target, _CryptoClusterIdGen()?, store.spec)
    let jobs: buffered.Writer = buffered.Writer
    var id = start
    var a = local_summary.keys
    var b = moving.keys
    var n: U64 = 0
    for body in bodies.values() do
      id = id +? 1
      let tagged = d.TraceID(d.Readings.decode(body)?).next()?
      let key = d.ByKey(tagged)
      let second = _Placement(key)?
      if tagged.reading.number == 1 then
        if second then b = b + 1 else a = a + 1 end
      end
      if (a + b) > 4096 then error end
      if second then n = n + 1 end
      if split and second then
        _ids.push(id)
        jobs.u64_be(id)
        _TransferBatch.put(jobs, body)
      else
        _jobs.push((id, tagged, key, second))
      end
      _out.push([])
    end
    if (target != id) or (target <= start) or (target > store.cuts.next(start))
    then
      error
    end
    left = _RangeStats(a, local_summary.total +? ((id - start) - n))
    right = _RangeStats(b, moving.total +? n)
    left.combined(right, target)?
    identity = _WorkId(session, pair.attempt, start, target, _ids.size())
    work =
      if split then
        let w: buffered.Writer = buffered.Writer
        identity.write(w, 1)
        w.writev(jobs.done())
        _TransferBatch.packet(w)
      else []
      end

  fun ref compute(
    images: _RangeImages,
    a: _TestRangeTable,
    b: (_TestRangeTable | None))
    ?
  =>
    for (id, tagged, key, second) in _jobs.values() do
      let owner = if second then b as _TestRangeTable else a end
      let bytes = _Join(owner.drive(tagged, key, id)?)
      _out.update((id - identity.first - 1).usize(), bytes)?
    end
    left.check(_RangePacket.of_table(a))?
    left_digest = a.save(images, pair)?
    match b
    | let table: _TestRangeTable =>
      right.check(_RangePacket.of_table(table))?
      right_digest = table.save(images, pair)?
    end

  fun ref accept(r: buffered.Reader) ? =>
    identity.check(r, 3)?
    right.check(_RangePacket.read(r)?)?
    right_digest = r.block(32)?
    if (r.u32_be()? != 2) or (r.u32_be()?.usize() != work.size()) then
      error
    end
    for id in _ids.values() do
      if r.u64_be()? != id then error end
      let bytes = _TransferBatch.read(r, 4096)?
      let raw = bytes.read_u32(0)?
      let len = ifdef littleendian then raw.bswap() else raw end
      if (len == 0) or (len.usize() != (bytes.size() - 4)) then error end
      _out.update((id - identity.first - 1).usize(), bytes)?
    end
    if r.size() != 0 then error end

  fun output(): _Bytes ? =>
    if (left_digest.size() != 32) or (right_digest.size() != 32) then error end
    let out = recover trn String end
    for bytes in _out.values() do
      if bytes.size() == 0 then error end
      out.append(bytes)
    end
    let result: String val = consume out
    result.array()

primitive \nodoc\ _RangePacket
  fun of_table(table: _TestRangeTable box): _RangeStats =>
    _RangeStats(table.size(), table.total)

  fun read(r: buffered.Reader): _RangeStats ? =>
    let keys = r.u32_be()?.usize()
    let total = r.u64_be()?
    if (keys > 4096) or (keys.u64() > total) or
      ((keys == 0) != (total == 0))
    then
      error
    end
    _RangeStats(keys, total)

  fun work(
    r: buffered.Reader,
    expected: _Bytes,
    pos: U64,
    cuts: _LiveCuts)
    : _WorkId ?
  =>
    if (r.u8()? != 1) or (r.u8()? != 1) then error end
    let session: _Bytes = r.block(16)?
    if (not _DigestBytes.equal(session, expected)) or (r.u8()? != 1) then
      error
    end
    let attempt: _Bytes = r.block(16)?
    let first = r.u64_be()?
    let last = r.u64_be()?
    let count = r.u32_be()?.usize()
    if (not _ClusterIdBytes.valid(attempt)) or (pos != first) or
      (first < cuts.grow) or (last <= first) or (last > cuts.shrink) or
      (last > cuts.next(first)) or (count.u64() > (last - first))
    then
      error
    end
    _WorkId(session, attempt, first, last, count)
