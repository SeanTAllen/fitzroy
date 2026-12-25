use buffered = "buffered"
use crypto = "crypto"

interface ref _ImageOutput
  fun ref writev(data: Array[ByteSeq] val): Bool

class _ImageWriter
  let _output: _ImageOutput
  embed _cursor: _ImageCursor
  embed _writer: buffered.Writer = buffered.Writer

  new create(
    output: _ImageOutput,
    limits: Array[USize] val,
    digest: crypto.Digest)
  =>
    _output = output
    _cursor = _ImageCursor(limits, digest)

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
      let digest = _cursor.finish()?
      if not _output.writev([as ByteSeq: digest]) then
        _cursor.reject(_ImageIOError)?
      end
    else _cursor.failure()
    end
