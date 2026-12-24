class val TCPSinkConfig[A: Any val]
  """
  Connect to the receiver at a numeric IP address and nonzero port.
  """
  let _encoder: TCPSinkEncoder[A]
  let _host: String
  let _port: U16

  new val create(encoder: TCPSinkEncoder[A], host: String, port: U16) =>
    """
    Set the encoder and receiver address. Fitzroy checks both endpoints
    at launch before it connects to the receiver. Pony treats 0.0.0.0
    and :: as loopback destinations.
    """
    _encoder = encoder
    _host = host
    _port = port

  fun _address(): String => _host
  fun _service(): U16 => _port
  fun _encode_with(): TCPSinkEncoder[A] => _encoder
