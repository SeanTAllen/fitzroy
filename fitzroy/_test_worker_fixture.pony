use crypto = "crypto"
use files = "files"
use pt = "pony_test"

primitive \nodoc\ _TestWorkerFixture
  fun id(): _Bytes => "lineage-12345678".array()
  fun other(): _Bytes => "lineage-87654321".array()
  fun gen(): _FixedClusterGen => _FixedClusterGen(id())

  fun spec(): _CommittedSpec ? =>
    let app = _CoordApp.two_keyed()
    let replay = app._checkpoint_spec("Worker", "r1") as _CheckpointSpec
    _CommittedSpec(replay, _ReceiverFixture.id(), "binary")?

  fun file(d: files.FilePath, name: String = "output.epoch")
    : files.FilePath ?
  =>
    _ReceiverFixture.path(d, name)?

  fun bytes(
    job: _CommittedSpec,
    lineage: _Bytes,
    epoch: U64,
    magic: String = "FZWE\x01")
    : _Bytes ?
  =>
    let digest = crypto.Digest.sha256()? .> append(job.description)?.final()?
    let header =
      recover val
        let a = Array[U8] .> append(magic.array()) .> append(lineage)
        var shift: U64 = 64
        while shift > 0 do
          shift = shift - 8
          a.push((epoch >> shift).u8())
        end
        a.append(digest)
        a
      end
    let sum = crypto.Digest.sha256()? .> append(header)?.final()?
    _Join([header; sum])

  fun seed(
    d: files.FilePath,
    data: _Bytes,
    mask: USize = 10,
    temp: _Bytes = "torn".array(),
    current: _Bytes = [],
    pending: _Bytes = [],
    names: Array[String] val = _TestWorkerFixture._names())
    ?
  =>
    for (i, name) in names.pairs() do
      if (mask and (USize(1) << i)) != 0 then
        let contents: _Bytes =
          match i
          | 5 => pending
          | 4 => current
          | 3 => data
          | 2 => temp
          else []
          end
        _CoordApp.write_raw(file(d, name)?, contents)?
      end
    end

  fun check(
    h: pt.TestHelper,
    d: files.FilePath,
    data: _Bytes,
    mask: USize = 10,
    temp: _Bytes = "torn".array(),
    current: _Bytes = [],
    pending: _Bytes = [])
    ?
  =>
    try verify(d, data, mask, temp, current, pending)?
    else
      h.fail("unexpected worker files in " + d.path)
      error
    end

  fun verify(
    d: files.FilePath,
    data: _Bytes,
    mask: USize = 10,
    temp: _Bytes = "torn".array(),
    current: _Bytes = [],
    pending: _Bytes = [],
    names: Array[String] val = _TestWorkerFixture._names())
    ?
  =>
    var count: USize = 0
    for (i, name) in names.pairs() do
      let path = file(d, name)?
      if (mask and (USize(1) << i)) == 0 then
        if path.exists() then error end
      else
        count = count + 1
        let info = files.FileInfo(path)?
        if (not info.file) or info.symlink then error end
        let want: _Bytes =
          match i
          | 5 => pending
          | 4 => current
          | 3 => data
          | 2 => temp
          else []
          end
        if want.size() != info.size then error end
        if want.size() > 0 then
          if not _DigestBytes.equal(want, _ReadAllBytes(path)?) then error end
        end
      end
    end
    let dir = files.Directory(d)?
    try if count != dir.entries()?.size() then error end
    else error
    then dir.dispose()
    end

  fun _names(): Array[String] val =>
    [ "output.init"; "output.lock"; "output.tmp"; "output.epoch"
      "output.current"; "output.pending" ]

  fun reserved(
    h: pt.TestHelper,
    d: files.FilePath,
    job: _CommittedSpec,
    lineage: _Bytes,
    session: U64)
    ?
  =>
    let worker = _TestReserve(d, job, lineage)? as _ReservedWorker
    worker.dispose()
    h.assert_eq[U64](session, worker.decision().session)
    let b = worker.decision().binding
    h.assert_array_eq[U8](job.receiver, b.receiver)
    h.assert_array_eq[U8](lineage, b.lineage)
    h.assert_eq[String](job.replay.stream_id, b.stream)
    h.assert_eq[String](job.schema, b.schema)
    check(h, d, bytes(job, lineage, session)?)?

  fun reject(result: (_ReservedWorker | _StoreLocked | String)) ? =>
    match result
    | let _: String => None
    | let w: _ReservedWorker =>
      w.dispose()
      error
    else error
    end
