class val TCPSourceConfig[A: Any val]
  """
  Listen at a numeric IP address. Port zero requests an available port.
  """
  let _handler: SourceHandler[A]
  let _header: (_Header | None)
  let _host: String
  let _port: U16

  new val u32_be(handler: SourceHandler[A], host: String, port: U16) =>
    """
    Read a four-byte big-endian body length followed by that many bytes.
    The largest body is 1 MiB. Fitzroy validates the address at launch.
    """
    _handler = handler
    _header = None
    _host = host
    _port = port

  new val framed(handler: FramedSourceHandler[A], host: String, port: U16) =>
    """
    Use the handler to read a header and decode each body. Fitzroy checks
    the address and header size before it opens either connection.
    """
    _handler = handler
    _header = handler
    _host = host
    _port = port

  fun _address(): String => _host
  fun _service(): U16 => _port
  fun _decode_with(): SourceHandler[A] => _handler

  fun _framing(): _Framing ? =>
    match _header
    | let header: _Header =>
      let size = header.header_length()
      if (size == 0) or (size > _Limits.bytes()) then error end
      (size, header)
    end
