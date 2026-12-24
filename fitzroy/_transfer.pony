use buffered = "buffered"
use m = "msgpack"

// The transfer sequence counts values. The frame number still identifies
// the original input, even after a split or a filter.
class _Transfer
  var _sequence: U64 = 0

  fun ref apply(
    chunks: Array[ByteSeq] val,
    frame: U64,
    key: (String | None) = None,
    encoded: Bool = false)
    : (Array[ByteSeq] val | String)
  =>
    (let size, _, let failure) =
      _Measure(chunks, if encoded then "output" else "peer" end)
    match failure
    | let reason: String => return reason
    end
    let header: buffered.Writer = buffered.Writer
    try
      _sequence = _sequence +? 1
      m.MessagePackEncoder.array(header, 6)
      m.MessagePackEncoder.uint(header, _Wire.version())
      m.MessagePackEncoder.uint(header, _Wire.data())
      m.MessagePackEncoder.uint(header, _sequence)
      m.MessagePackEncoder.uint(header, frame)
      match key
      | let bytes: String =>
        if bytes.size() > _Limits.bytes() then return "peer / key too large" end
        m.MessagePackEncoder.bin(header, bytes)?
      else
        m.MessagePackEncoder.nil(header)
      end
      // bin32 with a single length for all chunks. Writer.write would
      // copy small buffers into the header.
      header.u8(0xc6)
      header.u32_be(size.u32())
      let prefix: buffered.Writer = buffered.Writer
      prefix.u32_be((header.size() + size).u32())
      let metadata = header.done()
      prefix.reserve_chunks(1 + metadata.size() + chunks.size())
      let output = prefix.done()
      output.append(consume metadata)
      for chunk in chunks.values() do
        if chunk.size() > 0 then output.push(chunk) end
      end
      consume output
    else
      if encoded then "peer / cannot encode transfer / encoded output"
      else "peer / cannot encode transfer"
      end
    end

class val _Record
  let frame: U64
  let key: (String | None)
  let body: _Bytes

  new val create(data: _Bytes, expected: U64, previous: U64, keyed: Bool) ? =>
    if data.size() > _Wire.limit() then error end
    let reader = m.ZeroCopyReader
    reader.append(data)
    if m.MessagePackZeroCopyDecoder.array(reader)? != 6 then error end
    if m.MessagePackZeroCopyDecoder.uint(reader)? != _Wire.version() then
      error
    end
    if m.MessagePackZeroCopyDecoder.uint(reader)? != _Wire.data() then
      error
    end
    let sequence = m.MessagePackZeroCopyDecoder.uint(reader)?
    if (sequence == 0) or (sequence != expected) then error end
    frame = m.MessagePackZeroCopyDecoder.uint(reader)?
    if (frame == 0) or (frame < previous) then error end
    key =
      if keyed then
        let bytes = m.MessagePackZeroCopyDecoder.byte_array(reader)?
        if bytes.size() > _Limits.bytes() then error end
        String.from_array(bytes)
      else
        m.MessagePackZeroCopyDecoder.nil(reader)?
      end
    body = m.MessagePackZeroCopyDecoder.byte_array(reader)?
    if (body.size() > _Limits.bytes()) or (reader.size() != 0) then error end

primitive _Wire
  fun version(): U64 => 1
  fun data(): U64 => 1

  fun limit(): USize =>
    // One array, four unsigned integers and two binary headers.
    (_Limits.bytes() * 2) + 5 + (4 * 9) + (2 * 5)
