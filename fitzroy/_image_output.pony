use buffered = "buffered"
use crypto = "crypto"

interface ref _ImageOutput
  fun ref writev(data: Array[ByteSeq] val): Bool

class _ImageWriter
  let _output: _ImageOutput
  embed _cursor: _ImageCursor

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
      let out: buffered.Writer = buffered.Writer
      out.write(_Image.magic())
      out.u32_be(description.size().u32())
      out.write(description)
      out.u64_be(position)
      _write(out.done())?
    else _cursor.failure()
    end

  fun ref section(count: U64): (_ImageError | None) =>
    try
      _cursor.expect_section()?
      _cursor.section(count)?
      let out: buffered.Writer = buffered.Writer
      out.u64_be(count)
      _write(out.done())?
    else _cursor.failure()
    end

  fun ref entry(key: String, chunks: Array[ByteSeq] val)
    : (_ImageError | None)
  =>
    try
      _cursor.entry()?
      (let size, _, let failure) = _Measure(chunks, "state")
      if (key.size() > _Limits.bytes()) or (failure isnt None) then
        _cursor.reject(_ImageInvalid)?
      end
      let out: buffered.Writer = buffered.Writer
      out.u32_be(key.size().u32())
      out.u32_be(size.u32())
      // Writer.write copies short chunks. Attach them after the lengths.
      let record = out.done()
      if key.size() > 0 then record.push(key) end
      for chunk in chunks.values() do
        if chunk.size() > 0 then record.push(chunk) end
      end
      _write(consume record)?
    else _cursor.failure()
    end

  fun ref _write(chunks: Array[ByteSeq] val) ? =>
    for chunk in chunks.values() do _cursor.append(chunk)? end
    if not _output.writev(chunks) then _cursor.reject(_ImageIOError)? end

  fun ref finish(): (_ImageError | None) =>
    try
      let digest = _cursor.finish()?
      if not _output.writev([as ByteSeq: digest]) then
        _cursor.reject(_ImageIOError)?
      end
    else _cursor.failure()
    end
