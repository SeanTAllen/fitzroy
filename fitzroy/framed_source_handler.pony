interface val FramedSourceHandler[A: Any val] is SourceHandler[A]
  """
  Read a fixed-size header before each body. A header error stops the run.
  The inherited decode method receives only the body.
  """
  fun header_length(): USize
    """
    Return the header size in bytes. Fitzroy calls this once at launch.
    The size must be between 1 byte and 1 MiB inclusive.
    """

  fun payload_length(header: Array[U8] iso): USize ?
    """
    Read one complete header and return its body size in bytes. Zero
    specifies one empty body. The largest body is 1 MiB. Raise an error
    to reject a malformed header.
    """
