use files = "files"
use d = "../examples/multi_partition_detector"
use buffered = "buffered"
use proc = "process"

class \nodoc\ iso _LivePipe is InputNotify
  let _peer: _LiveCompute
  let _frames: _Frames = _Frames(_TransferBatch.limit())

  new iso create(peer: _LiveCompute) => _peer = peer

  fun ref apply(data: Array[U8] iso) =>
    _frames.receive(consume data)
    while true do
      match _frames.next()
      | let packet: _Bytes => _peer.packet(packet)
      | None => return
      else
        _peer.failed()
        return
      end
    end

  fun ref read_failed() => _peer.failed()
  fun ref dispose() => _peer.closed(_frames.empty())

actor \nodoc\ _LiveCompute
  let _env: Env
  var _session: _Bytes = []
  var _mode: String = ""
  var _images: (_RangeImages | None) = None
  var _table: (_TestRangeTable | None) = None
  var _position: U64 = 0
  var _count: USize = 0
  var _busy: Bool = false
  var _closed: Bool = false

  new create(env: Env) =>
    _env = env
    try
      let path = files.FilePath(files.FileAuth(env.root), env.args(2)?)
      _mode = env.args(3)?
      _session = _ParseId(env.args(4)?)?
      let cuts =
        _LiveCuts(
          env.args(6)?.u64()?, env.args(7)?.u64()?, env.args(8)?.u64()?)?
      (let dir, let fd) =
        _StorageUtil.open_directory(path) as (files.Directory, _OwnedFD)
      let images = _RangeImages(dir, fd, cuts)?
      _images = images
      let m = images.current()?
      if _ReceiverHex(_RangeHash(m.encode(cuts)?)?) != env.args(5)? then
        error
      end
      let proof = _Install.proof(_session, m, cuts)?
      let table = _TestRangeTable.load(images, m, 1)?
      _table = table
      _position = m.pair.pos
      if _mode == "kill-load" then _kill() end
      let w: buffered.Writer = buffered.Writer
      if _mode == "bad-ready" then
        w.write(proof.trim(0, proof.size() - 1))
        w.u8(proof(proof.size() - 1)? xor 1)
      else w.write(proof)
      end
      _RangePacket.of_table(table).write(w)
      w.u32_be(images.reads.u32())
      env.input(_LivePipe(this), 8192)
      _send(w)
    else _fail()
    end

  fun _kill() =>
    ifdef posix then @raise(I32(9)) end

  fun _send(w: buffered.Writer) =>
    let body = _Join(w.done())
    _TransferBatch.put(w, body)
    _env.out.writev(w.done())
    _env.out.flush()

  be packet(data: _Bytes) =>
    if _closed then return end
    try
      if _busy then error end
      let images = _images as _RangeImages
      let r: buffered.Reader = buffered.Reader
      r.append(data)
      let job = _RangePacket.work(r, _session, _position, images.cuts)?
      _count = _count + 1
      _busy = true
      let w: buffered.Writer = buffered.Writer
      let bad = (_count == 2) and (_mode == "wrong-start")
      job.write(w, 2, if bad then _mode else "" end)
      _send(w)
      _work(job, data.trim(data.size() - r.size()), data.size() + 4)
    else _fail()
    end

  be _work(job: _WorkId, bodies: _Bytes, received: USize) =>
    if _closed then return end
    try
      let images = _images as _RangeImages
      let table = _table as _TestRangeTable
      let r: buffered.Reader = buffered.Reader
      r.append(bodies)
      let fault = if _count == 2 then _mode else "" end
      if fault == "kill-second" then _kill() end
      let results: buffered.Writer = buffered.Writer
      var previous = job.first
      var i: USize = 0
      while i < job.count do
        let id = r.u64_be()?
        if (id <= previous) or (id > job.last) then error end
        let body = _TransferBatch.read(r, 264)?
        let tagged = d.TraceID(d.Readings.decode(body)?).next()?
        let key = d.ByKey(tagged)
        if not _Placement(key)? then error end
        let bytes = _Join(table.drive(tagged, key, id)?)
        i = i + 1
        if (fault != "missing") or (i != job.count) then
          let duplicate = (i == 2) and (fault == "duplicate")
          results.u64_be(if duplicate then previous else id end)
          if (fault == "nested") and (i == 1) then
            results.u32_be((bytes.size() * 2).u32())
            results.write(bytes)
            results.write(bytes)
          else _TransferBatch.put(results, bytes)
          end
        end
        previous = id
      end
      if (r.size() != 0) or (table.size() > 4096) then error end
      let pair = _RangePair(job.last, job.attempt, images.spec)
      let digest = table.save(images, pair)?
      if fault == "kill-image" then _kill() end
      let w: buffered.Writer = buffered.Writer
      job.write(w, 3, if fault == "wrong-start" then "" else fault end)
      _RangePacket.of_table(table).write(w)
      w.write(digest)
      w.u32_be(images.reads.u32())
      w.u32_be(received.u32())
      w.writev(results.done())
      if fault == "suffix" then w.u8(1) end
      _send(w)
      _position = job.last
      _busy = false
    else _fail()
    end

  be failed() => _fail()

  fun ref _dispose() =>
    _closed = true
    match _images
    | let images: _RangeImages =>
      images.fd.dispose()
      images.dir.dispose()
    end
    _images = None

  fun ref _fail() =>
    _dispose()
    _env.exitcode(2)
    _env.input.dispose()

  be closed(clean: Bool) =>
    if _busy or (not clean) or (_mode == "bad-exit") then _fail()
    else _dispose()
    end

class \nodoc\ iso _LiveResponses is proc.ProcessNotify
  let _owner: _LiveOwner
  let _frames: _Frames = _Frames(_TransferBatch.limit())
  let _outside: Bool

  new iso create(owner: _LiveOwner, outside: Bool) =>
    _owner = owner
    _outside = outside

  fun ref stdout(pm: proc.ProcessMonitor ref, data: Array[U8] iso) =>
    _frames.receive(consume data)
    while true do
      match _frames.next()
      | let packet: _Bytes =>
        try
          if _outside and (packet(1)? == 3) then
            _frames.receive(recover iso [as U8: 0] end)
          end
          if (packet(1)? != 2) and (not _frames.empty()) then error end
          _owner.packet(packet)
        else
          _owner.failed("peer framing")
          return
        end
      | None => return
      else
        _owner.failed("peer size")
        return
      end
    end

  fun ref stderr(pm: proc.ProcessMonitor ref, data: Array[U8] iso) =>
    _owner.failed("peer stderr")

  fun ref failed(pm: proc.ProcessMonitor ref, reason: proc.ProcessError) =>
    _owner.failed("peer monitor")

  fun ref dispose(p: proc.ProcessMonitor ref, status: proc.ProcessExitStatus) =>
    _owner.exited((status == proc.Exited(0)) and _frames.empty())
