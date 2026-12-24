primitive _Oversized

class _Frames
  var _input: Array[U8] iso = recover Array[U8] end
  let _empty: Array[U8] val = []
  let _limit: USize

  new create(limit: USize) => _limit = limit

  fun ref receive(data: Array[U8] iso) =>
    if empty() then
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

  fun ref empty(): Bool => _input.size() == 0

  fun ref next(): (Array[U8] val | _Oversized | None) =>
    if _input.size() < 4 then return None end
    try
      let raw = _input.read_u32(0)?
      let length = ifdef littleendian then raw.bswap() else raw end
      let size = length.usize()
      if size > _limit then return _Oversized end
      if (_input.size() - 4) < size then return None end
      _input.trim_in_place(4)
      if size == 0 then return _empty end
      let buffer = _input = recover Array[U8] end
      (let payload, _input) = (consume buffer).chop(size)
      consume payload
    else
      _Unreachable()
    end
