use buffered = "buffered"
use crypto = "crypto"
use files = "files"

primitive \nodoc\ _RangeHash
  fun apply(bytes: _Bytes): _Bytes ? =>
    crypto.Digest.sha256()? .> append(bytes)?.final()?

class \nodoc\ val _RangePair
  let pos: U64
  let attempt: _Bytes
  let spec: _Bytes

  new val create(position: U64, id: _Bytes, description: _Bytes) =>
    pos = position
    attempt = id
    spec = description

  fun leaf(side: U8): String =>
    "range-" + _ReceiverHex(attempt) + "-" + pos.string() + "-" + side.string()

  fun header(side: U8): _Bytes =>
    let w: buffered.Writer = buffered.Writer
    w.write("FZRI\x01")
    w.write(spec)
    w.write(attempt)
    w.u64_be(pos)
    w.u8(side)
    _Join(w.done())

class \nodoc\ val _RangeManifest
  let pair: _RangePair
  let epoch: U8
  let left: _Bytes
  let right: _Bytes

  new val create(pair': _RangePair, epoch': U8, a: _Bytes, b: _Bytes) =>
    pair = pair'
    epoch = epoch'
    left = a
    right = b

  fun due(cuts: _LiveCuts): Bool ? =>
    match epoch
    | 0 =>
      if pair.pos > cuts.grow then error end
      pair.pos == cuts.grow
    | 1 =>
      if (pair.pos < cuts.grow) or (pair.pos > cuts.shrink) then error end
      pair.pos == cuts.shrink
    | 2 =>
      if pair.pos < cuts.shrink then error end
      false
    else error
    end

  fun encode(cuts: _LiveCuts): _Bytes ? =>
    due(cuts)?
    let w: buffered.Writer = buffered.Writer
    w.write("FZRM\x01")
    w.write(pair.spec)
    w.u64_be(cuts.grow)
    w.u64_be(cuts.every)
    w.u64_be(cuts.shrink)
    w.u64_be(pair.pos)
    w.u8(epoch)
    w.write(pair.attempt)
    w.write(left)
    w.write(right)
    let body = _Join(w.done())
    w.write(body)
    w.write(_RangeHash(body)?)
    _Join(w.done())

  new val parse(data: _Bytes, spec: _Bytes, cuts: _LiveCuts) ? =>
    if data.size() != 182 then error end
    let r: buffered.Reader = buffered.Reader
    r.append(data)
    if (String.from_array(r.block(5)?) != "FZRM\x01") or
      (not _DigestBytes.equal(r.block(32)?, spec)) or
      (r.u64_be()? != cuts.grow) or (r.u64_be()? != cuts.every) or
      (r.u64_be()? != cuts.shrink)
    then
      error
    end
    let pos = r.u64_be()?
    epoch = r.u8()?
    let id: _Bytes = r.block(16)?
    if not _ClusterIdBytes.valid(id) then error end
    pair = _RangePair(pos, id, spec)
    left = r.block(32)?
    right = r.block(32)?
    if not _DigestBytes.equal(_RangeHash(data.trim(0, 150))?, r.block(32)?) then
      error
    end
    due(cuts)?

class \nodoc\ _RangeImages
  let dir: files.Directory
  let fd: _OwnedFD
  let cuts: _LiveCuts
  let spec: _Bytes
  var reads: USize = 0

  new create(
    dir': files.Directory,
    fd': _OwnedFD,
    cuts': _LiveCuts)
    ?
  =>
    dir = dir'
    fd = fd'
    cuts = cuts'
    spec = _DigestBytes.sha256(_TransferBatch.spec()?.description)?

  fun ref read(name: String, limit: USize): _Bytes ? =>
    reads = reads + 1
    (let f, let n) =
      _StorageUtil.open_regular_sized(dir, fd, name) as (_OwnedFD, USize)
    let input = _FileImageInput(f)
    try
      if (n == 0) or (n > limit) then error end
      let data = recover iso Array[U8](n) end
      while data.size() < n do
        let chunk: _Bytes = input.read(n - data.size())
        if (input.errno() isnt files.FileOK) or (chunk.size() == 0) then
          error
        end
        data.copy_from(chunk, 0, data.size(), chunk.size())
      end
      if (input.read(1).size() != 0) or (input.errno() isnt files.FileEOF) then
        error
      end
      consume data
    else error
    then input.dispose()
    end

  fun image(name: String, data: _Bytes): _Bytes ? =>
    let sum = _RangeHash(data)?
    let f = _StorageUtil.open_private_create(dir, fd, name) as _OwnedFD
    let output = _FileImageOutput(f, dir.path.caps)
    if (not output.writev([as ByteSeq: data])) or
      (output.sync_and_close() isnt None)
    then
      output.dispose()
      error
    end
    sum

  fun ref current(): _RangeManifest ? =>
    _RangeManifest.parse(read("ranges.current", 182)?, spec, cuts)?

class \nodoc\ _RangeStore
  let dir: files.Directory
  let fd: _OwnedFD
  let cuts: _LiveCuts
  let spec: _Bytes
  let images: _RangeImages
  let _kill: _KillLedger

  new create(
    dir': files.Directory,
    fd': _OwnedFD,
    cuts': _LiveCuts,
    mode: String)
    ?
  =>
    dir = dir'
    fd = fd'
    cuts = cuts'
    images = _RangeImages(dir, fd, cuts)?
    spec = images.spec
    _kill = _KillLedger(dir.path, mode)

  fun sync() ? =>
    if _StorageUtil.sync_directory(fd, dir.path.caps) isnt None then error end

  fun ref publish(manifest: _RangeManifest, kind: String) ? =>
    let data = manifest.encode(cuts)?
    let point: String = kind + "-" + manifest.pair.pos.string()
    sync()?
    _kill.after("before-" + point)
    if _StorageUtil.write_and_rename(
      dir, fd, "ranges.pending", "ranges.current", data) isnt None
    then
      error
    end
    _kill.after("renamed-" + point)
    sync()?
    _kill.after("synced-" + point)
