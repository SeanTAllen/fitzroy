use buffered = "buffered"
use d = "../examples/multi_partition_detector"

class \nodoc\ iso _ComputePeer is InputNotify
  let _env: Env
  let _table: _Table = _TransferBatch.table()
  let _input: buffered.Reader = buffered.Reader
  var _size: USize = 0
  var _start: U64 = 0
  var _finish: U64 = 0
  var _done: Bool = false
  var _bad: Bool = false
  let _mode: String

  new iso create(env: Env, mode: String) =>
    _env = env
    _mode = mode

  fun ref apply(data: Array[U8] iso) =>
    try
      if _done or _bad then error end
      let bytes: _Bytes = consume data
      _input.append(bytes)
      if _size == 0 then
        if _input.size() < 4 then return end
        _size = _input.u32_be()?.usize()
        if (_size < 16) or (_size > _TransferBatch.limit()) then error end
      end
      if _input.size() < _size then return end
      if _input.size() != _size then error end
      _size = 0
      if _finish == 0 then _load()? else _process()? end
    else
      _bad = true
      _env.exitcode(2)
      _env.input.dispose()
    end

  fun ref _load() ? =>
    _start = _input.u64_be()?
    _finish = _input.u64_be()?
    if (_finish <= _start) or ((_finish - _start) > 4096) then error end
    load_entries()?
    let w: buffered.Writer = buffered.Writer
    w.u64_be(_start)
    w.u64_be(_finish)
    w.u32_be(_table.size().u32())
    _env.out.write(_Join(w.done()))
    _env.out.flush()

  fun ref load_entries() ? =>
    while _input.size() > 0 do
      let key = _TransferBatch.read_key(_input)?
      let data = _TransferBatch.read(_input, 288)?
      if not _Placement(key)? then error end
      _TransferBatch.history(key, data)?
      if _table.load(key, data) isnt None then error end
      if _table.size() > 4096 then error end
      if _mode == "kill-load" then
        ifdef posix then @raise(I32(9)) end
      end
    end

  fun ref restore(data: _Bytes): USize ? =>
    _input.append(data)
    load_entries()?
    _table.size()

  fun ref run(first: U64, last: U64, data: _Bytes): _Bytes ? =>
    _start = first
    _finish = last
    _input.append(data)
    _result()?

  fun ref _process() ? =>
    if (_input.u64_be()? != _start) or (_input.u64_be()? != _finish) then
      error
    end
    _env.out.write(_result()?)
    _env.out.flush()
    _done = true

  fun ref _result(): _Bytes ? =>
    let w: buffered.Writer = buffered.Writer
    w.u64_be(_start)
    w.u64_be(_finish)
    var prev = _start
    while _input.size() > 0 do
      let id = _input.u64_be()?
      if (id <= prev) or (id > _finish) then error end
      prev = id
      let tagged = d.TaggedReadings.decode(_TransferBatch.read(_input, 264)?)?
      if not _Placement(d.ByKey(tagged))? then error end
      let out = _TransferBatch.emit(_table, tagged, id)?
      if _mode == "kill-work" then
        ifdef posix then @raise(I32(9)) end
      end
      if _mode == "missing" then continue end
      if _mode == "duplicate" then
        w.u64_be(id)
        _TransferBatch.put(w, out)
      end
      w.u64_be(if _mode == "wrong-id" then id + 1 else id end)
      if (_mode == "extra") and (id == _finish) then
        w.u32_be((out.size() * 2).u32())
        w.write(out)
        w.write(out)
      else
        _TransferBatch.put(w, out)
      end
    end
    w.u32_be(_table.size().u32())
    for (key, data) in _TransferBatch.states(_table)?.values() do
      _TransferBatch.put(w, key)
      if (_mode == "stale") and (key == "b") then
        let state: d.History = d.History
        state.key = key
        state.latest = 1
        _TransferBatch.put(w, _Join(d.Histories.encode(state, buffered.Writer)))
      else
        _TransferBatch.put(w, data)
      end
    end
    if _mode == "trailing" then w.u8(0) end
    _Join(w.done())

  fun ref read_failed() => _bad = true

  fun ref dispose() =>
    if (not _done) or _bad then _env.exitcode(2) end
