interface val _Header
  fun header_length(): USize
  fun payload_length(header: Array[U8] iso): USize ?

type _Framing is ((USize, _Header) | None)
