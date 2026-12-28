use files = "files"
use pt = "pony_test"

class \nodoc\ _TestPairDisk
  let dir: files.FilePath
  let spec: _CommittedCoordSpec
  embed _entries: Array[(String, _Bytes, U64)] = Array[(String, _Bytes, U64)]

  new create(
    h: pt.TestHelper,
    job: _CommittedCoordSpec,
    epoch: U64 = 7,
    floor: (U64 | None) = None,
    current: (_Bytes | None) = None,
    prepared: (_Bytes | None) = None,
    record: (_Bytes | None) = None)
    ?
  =>
    dir = _ReceiverFixture.root(h)?
    spec = job
    let f = _TestPairFiles(spec.role)?
    let minimum = _PairFixture.epoch(job, epoch where floor = floor)
    let data =
      match record
      | let bytes: _Bytes => bytes
      else
        f.bytes(
          _TestWorkerFixture.id(), epoch, minimum.min_peer_epoch
          where job = spec)?
      end
    add("pair.lock", [])?
    add("pair.epoch", data)?
    match current
    | let data': _Bytes => add("pair.current", data')?
    end
    match prepared
    | let staged: _Bytes => add("pair.prepared", staged)?
    end

  fun ref add(file: String, data: _Bytes) ? =>
    let path = _TestWorkerFixture.file(dir, file)?
    _CoordApp.write_raw(path, data)?
    _entries.push((file, data, files.FileInfo(path)?.inode))

  fun check(h: pt.TestHelper) ? =>
    let d = files.Directory(dir)?
    try h.assert_eq[USize](_entries.size(), d.entries()?.size())
    else error
    then d.dispose()
    end
    for (file, bytes, inode) in _entries.values() do
      let path = _TestWorkerFixture.file(dir, file)?
      let info = files.FileInfo(path)?
      h.assert_eq[U64](inode, info.inode, file)
      h.assert_eq[USize](bytes.size(), info.size, file)
      if bytes.size() != 0 then
        h.assert_array_eq[U8](bytes, _ReadAllBytes(path)?, file)
      end
    end

  fun open(
    ops: (_LedgerOps | None) = None,
    entries: USize = 64,
    bytes: USize = 262_144,
    id: _Bytes = _TestWorkerFixture.id())
    : (_OpeningPair | _StoreLocked | String)
  =>
    _PairStorage.open(dir, spec, id, ops, entries, bytes)

  fun run(
    ops: (_LedgerOps | None) = None,
    id: _Bytes = _TestWorkerFixture.id())
    : (_VerifiedPairStore | String) ?
  =>
    let job =
      match \exhaustive\ open(ops where id = id)
      | let err: String => return err
      | let work: _OpeningPair => work
      | _StoreLocked => error
      end
    var turns: USize = 0
    while turns < 64 do
      match \exhaustive\ job.step()
      | let result: (_VerifiedPairStore | String) => return result
      | _StepProgress => turns = turns + 1
      end
    end
    job.dispose()
    error

  fun reject(h: pt.TestHelper, id: _Bytes = _TestWorkerFixture.id()) ? =>
    match \exhaustive\ run(where id = id)?
    | let s: _VerifiedPairStore =>
      s.dispose()
      h.fail("accepted invalid pair store")
    | let _: String => None
    end
    released(h)?

  fun released(h: pt.TestHelper) ? =>
    _WorkerLocks(h, dir, false, false, "pair.lock")?
    check(h)?
