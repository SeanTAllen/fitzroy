use buffered = "buffered"
use m = "msgpack"

// The transfer sequence counts values. The frame number still identifies
// the original input, even after a split or a filter.
class _Transfer
  let _epoch: (U64 | None)
  var _sequence: U64 = 0

  new create() => _epoch = None

  new for_epoch(epoch: (U64 | None) = None) ? =>
    match \exhaustive\ epoch
    | let ep: U64 =>
      if ep == 0 then error end
      _epoch = ep
    | None => _epoch = None
    end

  fun ref apply(
    chunks: Array[ByteSeq] val,
    frame: U64,
    key: (String | None) = None,
    encoded: Bool = false)
    : (Array[ByteSeq] val | String)
  =>
    (let size, let empty, let failure) =
      _Measure(chunks, if encoded then "output" else "peer" end)
    match failure
    | let reason: String => return reason
    end
    let header: buffered.Writer = buffered.Writer
    try
      _sequence = _sequence +? 1
      match \exhaustive\ _epoch
      | let ep: U64 =>
        m.MessagePackEncoder.array(header, 7)
        m.MessagePackEncoder.uint(header, _Wire.version_v2())
        m.MessagePackEncoder.uint(header, _Wire.data())
        m.MessagePackEncoder.uint(header, ep)
      | None =>
        m.MessagePackEncoder.array(header, 6)
        m.MessagePackEncoder.uint(header, _Wire.version())
        m.MessagePackEncoder.uint(header, _Wire.data())
      end
      m.MessagePackEncoder.uint(header, _sequence)
      m.MessagePackEncoder.uint(header, frame)
      match key
      | let bytes: String =>
        if bytes.size() > _Limits.bytes() then return "peer / key too large" end
        m.MessagePackEncoder.bin(header, bytes)?
      else
        m.MessagePackEncoder.nil(header)
      end
      _ScatterBin(header, size, empty, chunks)
    else
      if encoded then "peer / cannot encode transfer / encoded output"
      else "peer / cannot encode transfer"
      end
    end

primitive _ScatterBin
  fun apply(
    out: buffered.Writer,
    size: USize,
    empty: USize,
    chunks: Array[ByteSeq] val)
    : Array[ByteSeq] val
  =>
    // One bin32 covers all chunks, even when the record has no bytes.
    // Writer.write would copy small chunks into the header.
    out.u8(0xc6)
    out.u32_be(size.u32())
    let prefix: buffered.Writer = buffered.Writer
    prefix.u32_be((out.size() + size).u32())
    let metadata = out.done()
    prefix.reserve_chunks(1 + metadata.size() + (chunks.size() - empty))
    let output = prefix.done()
    output.append(consume metadata)
    for chunk in chunks.values() do
      if chunk.size() > 0 then output.push(chunk) end
    end
    consume output

class val _Record
  let frame: U64
  let key: (String | None)
  let body: _Bytes

  new val create(
    data: _Bytes,
    expected: U64,
    previous: U64,
    keyed: Bool,
    base_frame: U64 = 0,
    expected_epoch: (U64 | None) = None)
    ?
  =>
    _Wire.check_epoch(base_frame, expected_epoch)?
    let max_size =
      match \exhaustive\ expected_epoch
      | let _: U64 => _Wire.limit_v2()
      | None => _Wire.limit()
      end
    if (data.size() == 0) or (data.size() > max_size) then error end
    let reader = m.ZeroCopyReader
    reader.append(data)
    let array_size = m.MessagePackZeroCopyDecoder.array(reader)?
    let wire_ver = m.MessagePackZeroCopyDecoder.uint(reader)?
    match \exhaustive\ expected_epoch
    | let _: U64 =>
      if (array_size != 7) or (wire_ver != _Wire.version_v2()) then error end
    | None =>
      if (array_size != 6) or (wire_ver != _Wire.version()) then error end
    end
    if m.MessagePackZeroCopyDecoder.uint(reader)? != _Wire.data() then
      error
    end
    match \exhaustive\ expected_epoch
    | let ep: U64 =>
      if m.MessagePackZeroCopyDecoder.uint(reader)? != ep then error end
    | None => None
    end
    let sequence = m.MessagePackZeroCopyDecoder.uint(reader)?
    if (sequence == 0) or (sequence != expected) then error end
    frame = m.MessagePackZeroCopyDecoder.uint(reader)?
    if (frame == 0) or (frame <= base_frame) or (frame < previous) then
      error
    end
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
  fun version_v2(): U64 => 2
  fun data(): U64 => 1

  fun limit(): USize =>
    // One array, four unsigned integers and two binary headers.
    (_Limits.bytes() * 2) + 5 + (4 * 9) + (2 * 5)

  fun limit_v2(): USize =>
    // One array, five unsigned integers (including epoch) and two binary
    // headers.
    (_Limits.bytes() * 2) + 5 + (5 * 9) + (2 * 5)

  fun check_epoch(base_frame: U64, expected_epoch: (U64 | None)) ? =>
    match \exhaustive\ expected_epoch
    | let ep: U64 => if ep == 0 then error end
    | None => if base_frame != 0 then error end
    end
