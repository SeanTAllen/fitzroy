use buffered = "buffered"

interface val Codec[A: Any val]
  """
  Convert one immutable value to bytes and back. Decoding must preserve
  the fields and key bytes that downstream stages observe. Do not rely on
  object identity or on earlier calls.
  Single-worker runs ignore worker codec registrations. A committed
  sink takes its own codec. Fitzroy calls schema and encode on that
  codec. It stores the encoded bytes without calling decode.
  """
  fun schema(): String
    """
    Return a stable, nonempty name for this type and format revision.
    Use a distinct name for each combination in the application.
    """

  fun encode(input: A, writer: buffered.Writer): Array[ByteSeq] val ?
    """
    Return the buffers in order. Each call gets a fresh writer.
    An empty encoding represents one value. Raise an error on failure.
    """

  fun decode(data: Array[U8] val): A ?
    """
    Read one complete encoding. Reject malformed data and extra bytes.
    """
