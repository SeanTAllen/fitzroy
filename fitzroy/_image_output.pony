use buffered = "buffered"
use crypto = "crypto"

interface ref _ImageOutput
  fun ref writev(data: Array[ByteSeq] val): Bool

class _ImageWriter
  let _output: _ImageOutput
  embed _cursor: _ImageCursor
  embed _writer: buffered.Writer = buffered.Writer
  var _finished_digest: (_Bytes | None) = None

  new create(
    output: _ImageOutput,
    limits: Array[USize] val,
    digest': crypto.Digest)
  =>
    _output = output
    _cursor = _ImageCursor(limits, digest')

  fun digest(): (_Bytes | None) => _finished_digest

  fun ref header(description: String, position: U64): (_ImageError | None) =>
    try
      _cursor.header(description)?
      _cursor.start(position)
      _writer.write(_Image.magic())
      _writer.u32_be(description.size().u32())
      _writer.write(description)
      _writer.u64_be(position)
      _write(_writer.done())?
    else _cursor.failure()
    end

  fun ref header_v2(
    description: String,
    meta: _ImageMeta,
    role: _CoordRole)
    : (_ImageError | None)
  =>
    try
      _cursor.header(description)?
      if not meta.valid_for(role) then _cursor.reject(_ImageInvalid)? end
      _cursor.start(meta.position)
      _writer.write(_Image.magic_v2())
      _writer.u32_be(description.size().u32())
      _writer.write(description)
      _writer.u64_be(meta.position)
      _writer.u64_be(meta.cp_id)
      _writer.u64_be(meta.commit_epoch)
      _writer.u8(_CoordRoleByte(role))
      _writer.write(meta.peer_digest)
      _write(_writer.done())?
    else _cursor.failure()
    end

  fun ref _header_committed(
    description: String,
    position: U64,
    session: U64,
    receipt: _LedgerReceipt)
    : (_ImageError | None)
  =>
    try
      _cursor.header(description)?
      _cursor.start(position)
      _writer.write(_CommittedImage.magic())
      _writer.u32_be(description.size().u32())
      _writer.write(description)
      _writer.u64_be(position)
      _writer.u64_be(receipt.cp_id)
      _writer.u64_be(session)
      _writer.write(receipt.binding.lineage)
      _ReceiptBytes.write(_writer, receipt)
      _write(_writer.done())?
    else _cursor.failure()
    end

  fun ref _header_pair(
    spec: _CommittedCoordSpec,
    cluster: _Bytes,
    request: _CoordPrepare,
    evidence: (_Bytes | _LedgerReceipt))
    : (_ImageError | None)
  =>
    try
      _cursor.header(spec.description)?
      _cursor.start(request.position)
      _writer.write(_PairImage.magic())
      _writer.u32_be(spec.description.size().u32())
      _writer.write(spec.description)
      _writer.u64_be(request.position)
      _writer.u64_be(request.cp_id)
      _writer.u64_be(request.epoch)
      _writer.u8(_CoordRoleByte(spec.role))
      _writer.write(cluster)
      match \exhaustive\ evidence
      | let digest': _Bytes => _writer.write(digest')
      | let receipt: _LedgerReceipt => _ReceiptBytes.write(_writer, receipt)
      end
      _write(_writer.done())?
    else _cursor.failure()
    end

  fun ref section(count: U64): (_ImageError | None) =>
    try
      _cursor.expect_section()?
      _cursor.section(count)?
      _writer.u64_be(count)
      _write(_writer.done())?
    else _cursor.failure()
    end

  // Return a flat 2-tuple to avoid per-entry USize boxing. Check the
  // second element before using the byte count.
  fun ref entry(key: String, chunks: Array[ByteSeq] val)
    : (USize, (_ImageError | None))
  =>
    try
      _cursor.entry()?
      (let size, let empty, let err) = _Measure.check(chunks)
      if (key.size() > _Limits.bytes()) or (err isnt None) then
        _cursor.reject(_ImageInvalid)?
      end
      _writer.u32_be(key.size().u32())
      _writer.u32_be(size.u32())
      let count =
        1 + (if key.size() > 0 then 1 else 0 end) + (chunks.size() - empty)
      _writer.reserve_chunks(count)
      // Writer.write copies short chunks. Attach them after the lengths.
      let record = _writer.done()
      if key.size() > 0 then record.push(key) end
      var i: USize = 0
      while i < chunks.size() do
        let chunk = chunks(i)?
        if chunk.size() > 0 then record.push(chunk) end
        i = i + 1
      end
      _write(consume record)?
      (_Image.entry_header_size() + key.size() + size, None)
    else
      (0, _cursor.failure())
    end

  fun ref _write(chunks: Array[ByteSeq] val) ? =>
    var i: USize = 0
    while i < chunks.size() do
      _cursor.append(chunks(i)?)?
      i = i + 1
    end
    if not _output.writev(chunks) then _cursor.reject(_ImageIOError)? end

  fun ref finish(): (_ImageError | None) =>
    try
      let computed = _cursor.finish()?
      if not _output.writev([as ByteSeq: computed]) then
        _cursor.reject(_ImageIOError)?
      end
      _finished_digest = computed
      None
    else _cursor.failure()
    end
