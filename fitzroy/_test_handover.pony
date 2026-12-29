use json = "json"
use crypto = "crypto"
use buffered = "buffered"
use c = "collections"
use d = "../examples/multi_partition_detector"

type _Table is _Keyed[d.Tagged, String, d.History]

primitive \nodoc\ _TransferBatch
  fun spec(): _CheckpointSpec ? =>
    let config = ReplaySourceConfig[d.Reading](d.Readings, "127.0.0.1", 0, "s")
    let app = Fitzroy.replay_source[d.Reading]("Detector", config)
      .to(d.TraceID, 1).key_by(d.ByKey)
      .to(d.TraceWindow, 1_000_000, d.Histories)
      .to_sink(TCPSinkConfig[String](d.Frames, "127.0.0.1", 1))
      .with_codec(d.Readings)
      .with_codec(d.TaggedReadings)
    app._checkpoint_spec("multi_partition_detector", "detector/1")
      as _CheckpointSpec

  fun table(): _Table =>
    let config = ReplaySourceConfig[d.Reading](d.Readings, "127.0.0.1", 0, "s")
    let start = _ReplayStart[d.Reading](config)
    let trace = _Split[d.Reading, d.Tagged](start, d.TraceID, 1)
    let stage =
      _Via[d.Tagged, String, d.History](
        trace, d.ByKey, d.TraceWindow, 1_000_000, d.Histories)
    _Table(stage, _Write[String](d.Frames), None, true)

  fun read(r: buffered.Reader, max_len: USize): _Bytes ? =>
    let n = r.u32_be()?.usize()
    if (n == 0) or (n > max_len) then error end
    r.block(n)?

  fun put(w: buffered.Writer, data: ByteSeq) =>
    w.u32_be(data.size().u32())
    w.write(data)

  fun packet(w: buffered.Writer): _Bytes =>
    let body = _Join(w.done())
    put(w, body)
    _Join(w.done())

  fun states(slot: _StateSlot box): Array[(String, _Bytes)] ? =>
    let entries = slot.entries() as _SlotEntries
    let result = Array[(String, _Bytes)]
    repeat
      (let key, let chunks, let status) = entries.next()
      if status is _SlotEnd then break end
      if status isnt None then error end
      result.push((key, _Join(chunks)))
    until false end
    if result.size() != slot.size() then error end
    result

  fun history(key: String, data: _Bytes): U64 ? =>
    let state = d.Histories.decode(data)?
    if (key != state.key) or (state.latest == 0) then error end
    state.latest

  fun read_key(r: buffered.Reader): String ? =>
    String.from_array(read(r, 256)?)

  fun emit(table': _Table, tagged: d.Tagged, id: U64): _Bytes ? =>
    _Join(table'(tagged, id) as _SinkBuffers)

  fun limit(): USize => 16_777_216

primitive \nodoc\ _Placement
  fun second(hash: U128): Bool => hash >= (U128.max_value() / 2)

  fun apply(key: String): Bool ? =>
    var hash: U128 = 0
    for b in crypto.MD5(key)?.values() do
      hash = (hash << 8) + b.u128()
    end
    second(hash)

class \nodoc\ _SplitOwners
  let local_table: _Table = _TransferBatch.table()
  let expected: c.Map[String, U64] = c.Map[String, U64]
  let load: _Bytes
  let loaded: USize

  new create(driver: _Driver, start: U64, finish: U64, live: Bool) ? =>
    let binding = driver._checkpoint_binding() as _CheckpointBinding box
    let w: buffered.Writer = buffered.Writer
    w.u64_be(start)
    if not live then w.u64_be(finish) end
    var n: USize = 0
    for (key, state) in _TransferBatch.states(binding.slots(0)?)?.values() do
      expected(key) = _TransferBatch.history(key, state)?
      if _Placement(key)? then
        _TransferBatch.put(w, key)
        _TransferBatch.put(w, state)
        n = n + 1
      elseif local_table.load(key, state) isnt None then error
      end
    end
    loaded = n
    load = _TransferBatch.packet(w)

class \nodoc\ _Interval
  let start: U64
  let finish: U64
  let _local: _Table
  let _final: _Driver
  let _expected: c.Map[String, U64]
  let _local_jobs: Array[(U64, d.Tagged)] = Array[(U64, d.Tagged)]
  let _remote: Array[U64] = Array[U64]
  let _outputs: Array[_Bytes] = Array[_Bytes]
  let _owners: Array[(String, Bool)] = Array[(String, Bool)]
  let load: _Bytes
  var work: _Bytes = []
  let loaded: USize

  new create(
    driver: _Driver,
    start': U64,
    count: USize,
    data: _Bytes)
    ?
  =>
    start = start'
    finish = start +? count.u64()
    if (start != driver.completed()) or (count == 0) or (count > 4096) or
      (driver._slot_size(0)? > 4096)
    then
      error
    end
    _final = _TransferBatch.spec()?._bind_at(finish)
    let owners = _SplitOwners(driver, start, finish, false)?
    _local = owners.local_table
    _expected = owners.expected
    loaded = owners.loaded
    load = owners.load
    let w: buffered.Writer = buffered.Writer
    let r: buffered.Reader = buffered.Reader
    r.append(data)
    var id: U64 = 0
    w.u64_be(start)
    w.u64_be(finish)
    while id < finish do
      let body = _TransferBatch.read(r, 264)?
      id = id + 1
      if id <= start then continue end
      _append(id, body, w)?
    end
    work = _TransferBatch.packet(w)

  new live(owners: _SplitOwners, start': U64, bodies: Array[_Bytes] val) ? =>
    start = start'
    finish = start +? bodies.size().u64()
    if (finish == start) or (bodies.size() > 4096) then error end
    _local = owners.local_table
    _expected = owners.expected
    loaded = owners.loaded
    load = owners.load
    _final = _TransferBatch.spec()?._bind_at(finish)
    let w: buffered.Writer = buffered.Writer
    w.u64_be(start)
    w.u64_be(finish)
    var id = start
    for body in bodies.values() do
      id = id + 1
      _append(id, body, w)?
    end
    work = _TransferBatch.packet(w)

  fun ref merged(): _Driver => _final

  fun ref _append(id: U64, body: _Bytes, w: buffered.Writer) ? =>
    let tagged = d.TraceID(d.Readings.decode(body)?).next()?
    let key = d.ByKey(tagged)
    let prev = try _expected(key)? else U64(0) end
    if tagged.reading.number != (prev +? 1) then error end
    _expected(key) = tagged.reading.number
    if _expected.size() > 4096 then error end
    _outputs.push([])
    if _Placement(key)? then
      _remote.push(id)
      w.u64_be(id)
      let parts = d.TaggedReadings.encode(tagged, buffered.Writer)
      _TransferBatch.put(w, _Join(parts))
    else
      _local_jobs.push((id, tagged))
    end

  fun ref local_work() ? =>
    for (id, tagged) in _local_jobs.values() do
      let result = _TransferBatch.emit(_local, tagged, id)?
      _outputs.update((id - start - 1).usize(), result)?
    end

  fun ref _install(key: String, state: _Bytes, remote: Bool) ? =>
    if (_Placement(key)? != remote) or
      (_TransferBatch.history(key, state)? != _expected(key)?)
    then
      error
    end
    if _final._load_slot(0, key, state) isnt None then error end
    if _expected.size() <= 8 then _owners.push((key, remote)) end

  fun ref join(data: _Bytes): _Bytes ? =>
    let r: buffered.Reader = buffered.Reader
    r.append(data)
    if (r.u64_be()? != start) or (r.u64_be()? != finish) then error end
    for id in _remote.values() do
      if r.u64_be()? != id then error end
      let result = _TransferBatch.read(r, 4096)?
      _outputs.update((id - start - 1).usize(), result)?
    end
    for (key, state) in _TransferBatch.states(_local)?.values() do
      _install(key, state, false)?
    end
    let count = r.u32_be()?.usize()
    if (count + _local.size()) != _expected.size() then error end
    var i: USize = 0
    while i < count do
      let key = _TransferBatch.read_key(r)?
      _install(key, _TransferBatch.read(r, 288)?, true)?
      i = i + 1
    end
    if (r.size() != 0) or (_final._slot_size(0)? != _expected.size()) then
      error
    end
    _final._seal_restore()
    let out = recover trn String end
    for bytes in _outputs.values() do out.append(bytes) end
    let output: String val = consume out
    output.array()

  fun report(env: Env, ids: Bool = false) =>
    if ids and (_outputs.size() <= 16) then
      for id in _remote.values() do env.out.print("frame " + id.string()) end
    end
    for (key, remote) in _owners.values() do
      let who = if remote then "peer " else "local " end
      env.out.print(who + json.JSONPrinter.print(key))
    end

  fun ref publish(env: Env, store: _CheckpointStore, mode: String) ? =>
    _StorageHelper._save_store(env, store, _final, _CrashStoreOps(mode))?
