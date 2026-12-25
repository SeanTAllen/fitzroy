use buffered = "buffered"
use m = "msgpack"

class val _ReplayData
  let frame: U64
  let body: Array[U8] val

  new val create(frame': U64, body': Array[U8] val) =>
    frame = frame'
    body = body'

class val _ReplayEnd
  let last_frame: U64

  new val create(last_frame': U64) => last_frame = last_frame'

class val _ReplayUnavailable
  let earliest_frame: U64

  new val create(earliest_frame': U64) => earliest_frame = earliest_frame'

type _ReplayInbound is (_ReplayData | _ReplayEnd | _ReplayUnavailable)

primitive _ReplayWire
  fun version(): U64 => 1

  fun limit(): USize =>
    // Worst-case non-compact MessagePack header for DATA/RESUME:
    // array_32 (5) + 3 * uint_64 (27) + bin_32 (5) + max payload (1 MiB).
    _Limits.bytes() + 5 + (3 * 9) + 5

  fun encode_resume(last_completed: U64, stream_id: String)
    : Array[ByteSeq] val ?
  =>
    if (stream_id.size() == 0) or (stream_id.size() > _Limits.bytes()) then
      error
    end
    let body: buffered.Writer = buffered.Writer
    m.MessagePackEncoder.array(body, 4)
    m.MessagePackEncoder.uint(body, version())
    m.MessagePackEncoder.uint(body, 1)
    m.MessagePackEncoder.uint(body, last_completed)
    m.MessagePackEncoder.bin(body, stream_id)?
    _frame(body)

  fun encode_checkpointed(last_completed: U64): Array[ByteSeq] val =>
    let body: buffered.Writer = buffered.Writer
    m.MessagePackEncoder.array(body, 3)
    m.MessagePackEncoder.uint(body, version())
    m.MessagePackEncoder.uint(body, 5)
    m.MessagePackEncoder.uint(body, last_completed)
    _frame(body)

  fun _frame(body: buffered.Writer): Array[ByteSeq] val =>
    let prefix: buffered.Writer = buffered.Writer
    prefix.u32_be(body.size().u32())
    let output = prefix.done()
    output.append(body.done())
    consume output

  fun decode_inbound(
    data: Array[U8] val,
    input: m.ZeroCopyReader = m.ZeroCopyReader)
    : (_ReplayInbound | String)
  =>
    if data.size() == 0 then return "invalid replay message" end
    if data.size() > limit() then return "frame exceeds limit" end
    if input.size() > 0 then
      try input.skip(input.size())? else _Unreachable() end
    end
    let result: (_ReplayInbound | String) =
      try
        input.append(data)
        let size = m.MessagePackZeroCopyDecoder.array(input)?
        if m.MessagePackZeroCopyDecoder.uint(input)? != version() then
          "unsupported replay protocol version"
        else
          let kind = m.MessagePackZeroCopyDecoder.uint(input)?
          let msg: (_ReplayInbound | String) =
            match (kind, size)
            | (2, 4) =>
              let frame = m.MessagePackZeroCopyDecoder.uint(input)?
              let body = m.MessagePackZeroCopyDecoder.byte_array(input)?
              if body.size() > _Limits.bytes() then
                "frame exceeds limit"
              else
                _ReplayData(frame, body)
              end
            | (3, 3) =>
              _ReplayEnd(m.MessagePackZeroCopyDecoder.uint(input)?)
            | (4, 3) =>
              _ReplayUnavailable(m.MessagePackZeroCopyDecoder.uint(input)?)
            else
              "invalid replay message"
            end
          match msg
          | let err: String => err
          else
            if input.size() != 0 then "invalid replay message" else msg end
          end
        end
      else
        "invalid replay message"
      end
    if input.size() > 0 then
      try input.skip(input.size())? else _Unreachable() end
    end
    result
