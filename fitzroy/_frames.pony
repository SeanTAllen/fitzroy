primitive _Oversized
primitive _InvalidHeader

class _Frames
  var _input: Array[U8] iso = recover Array[U8] end
  let _empty: Array[U8] val = []
  let _limit: USize
  let _framing: _Framing
  // Zero means no body is pending. Empty bodies complete immediately.
  var _pending: USize = 0

  new create(limit: USize, framing: _Framing = None) =>
    _limit = limit
    _framing = framing

  fun ref receive(data: Array[U8] iso) =>
    if _input.size() == 0 then
      _input = consume data
    else
      append(consume data)
    end

  fun ref append(data: ByteSeq) =>
    // Keep memory use independent of the number of reads per frame.
    let bytes =
      match \exhaustive\ data
      | let s: String => s.array()
      | let a: Array[U8] val => a
      end
    _input.copy_from(bytes, 0, _input.size(), bytes.size())

  fun ref empty(): Bool =>
    // A header can consume every buffered byte while its body is pending.
    (_pending == 0) and (_input.size() == 0)

  fun ref buffered(): USize => _input.size()

  fun ref next(): (Array[U8] val | _Oversized | _InvalidHeader | None) =>
    if _pending == 0 then
      let length: USize =
        match \exhaustive\ _framing
        | (let size: USize, let handler: _Header) =>
          if _input.size() < size then return None end
          try handler.payload_length(_take(size))?
          else return _InvalidHeader
          end
        | None =>
          if _input.size() < 4 then return None end
          try
            let raw = _input.read_u32(0)?
            _input.trim_in_place(4)
            ifdef littleendian then raw.bswap().usize() else raw.usize() end
          else
            _Unreachable()
            return None
          end
        end
      if length > _limit then return _Oversized end
      if length == 0 then return _empty end
      _pending = length
    end
    if _input.size() < _pending then return None end
    let count = _pending = 0
    _take(count)

  fun ref _take(size: USize): Array[U8] iso^ =>
    let buffer = _input = recover Array[U8] end
    (let bytes, _input) = (consume buffer).chop(size)
    consume bytes
