use buffered = "buffered"

interface val TCPSinkEncoder[A: Any val]
  """
  Encode one result for the sink. Each call receives a fresh writer.
  Return up to 64 buffers with a combined length of at most 1 MiB.
  The sink adds no framing. An empty result sends no bytes.
  """
  fun apply(input: A, writer: buffered.Writer): Array[ByteSeq] val
    """
    Return buffers in transmission order.
    """
