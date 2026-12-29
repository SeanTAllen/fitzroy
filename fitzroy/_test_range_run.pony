use buffered = "buffered"
use d = "../examples/multi_partition_detector"
use files = "files"

primitive \nodoc\ _RangeCommand
  fun apply(env: Env) =>
    try
      if env.args.size() != 10 then error end
      let path = files.FilePath(files.FileAuth(env.root), env.args(2)?)
      let cuts =
        _LiveCuts(
          env.args(7)?.u64()?, env.args(8)?.u64()?, env.args(9)?.u64()?)?
      let start = env.args(5)?.u64()?
      let count = env.args(6)?.u64()?
      let finish = start +? count
      if finish > 32768 then error end
      var pos = start
      var batches: USize = 0
      while pos < finish do
        batches = batches + 1
        if batches > 64 then error end
        pos = cuts.next(pos)
      end
      (let dir, let fd) =
        _StorageUtil.open_directory(path) as (files.Directory, _OwnedFD)
      try
        let lock =
          _FileLocks.open_existing(dir, fd, "ranges.lock") as _OwnedFD
        try
          let mode = env.args(3)?
          let store = _RangeStore(dir, fd, cuts, mode)?
          let run = _RangeRun(env, store, start, mode == "init")?
          run.advance(count)?
        else error
        then lock.dispose()
        end
      else error
      then
        fd.dispose()
        dir.dispose()
      end
    else
      env.err.print("failed ranges")
      env.exitcode(2)
    end

class \nodoc\ _RangeRun
  let _env: Env
  let _store: _RangeStore
  let _left: _TestRangeTable
  var _right: _TestRangeTable
  var _pos: U64
  var _epoch: U8

  new create(env: Env, store: _RangeStore, start: U64, init: Bool) ? =>
    _env = env
    _store = store
    _pos = start
    if init then
      if (start != 0) or (store.dir.entries()?.size() != 1) then error end
      _left = _TestRangeTable(0)
      _right = _TestRangeTable(1)
      _epoch = 0
      _save()?
    else
      let m = store.images.current()?
      if m.pair.pos != start then error end
      _epoch = m.epoch
      _left = _TestRangeTable.load(store.images, m, 0)?
      env.out.print("load 0 " + start.string())
      _right = _TestRangeTable.load(store.images, m, 1)?
      env.out.print("load 1 " + start.string())
      _check()?
      store.sync()?
      _report("restored")
      if m.due(store.cuts)? then _change(m)? end
    end

  fun _report(kind: String) =>
    _env.out.print(kind + " " + _pos.string() + " " + _epoch.string())

  fun _check() ? =>
    if ((_left.size() + _right.size()) > 4096) or
      ((_left.total +? _right.total) != _pos)
    then
      error
    end

  fun ref _change(m: _RangeManifest) ? =>
    let next = _RangeManifest(m.pair, _epoch + 1, m.left, m.right)
    _store.publish(next, "layout")?
    _epoch = next.epoch
    _report("layout")

  fun ref _save() ? =>
    _check()?
    let pair = _RangePair(_pos, _CryptoClusterIdGen()?, _store.spec)
    let a = _left.save(_store.images, pair)?
    let b = _right.save(_store.images, pair)?
    let m = _RangeManifest(pair, _epoch, a, b)
    _store.publish(m, "data")?
    _report("data")
    if m.due(_store.cuts)? then
      let installed = _TestRangeTable.load(_store.images, m, 1)?
      _env.out.print("load 1 " + _pos.string())
      if not installed.matches(_right) then error end
      _right = installed
      _change(m)?
    end

  fun ref advance(count: U64) ? =>
    let finish = _pos +? count
    if count > 0 then
      let path = files.FilePath(files.FileAuth(_env.root), _env.args(4)?)
      let r: buffered.Reader = buffered.Reader
      r.append(_ReadAllBytes(path)?)
      var i: U64 = 0
      while i < _pos do
        _TransferBatch.read(r, 264)?
        i = i + 1
      end
      while _pos < finish do
        let stop = _store.cuts.next(_pos).min(finish)
        while _pos < stop do
          let body = _TransferBatch.read(r, 264)?
          let tagged = d.TraceID(d.Readings.decode(body)?).next()?
          let key = d.ByKey(tagged)
          let owner = if _Placement(key)? then _right else _left end
          _pos = _pos + 1
          if owner is _right then
            if (_epoch == 1) and (owner.loaded_at < _store.cuts.grow) then
              error
            end
            if (_epoch == 2) and (owner.loaded_at < _store.cuts.shrink) then
              error
            end
          end
          owner.drive(tagged, key, _pos)?
          if (_left.size() + _right.size()) > 4096 then error end
        end
        _save()?
      end
    end
    _report("final")
