use buffered = "buffered"

interface val StateCodec[S: Any ref]
  """
  Convert state to bytes and back for checkpoints. Each call to encode
  or decode handles one key’s state or one occupied pane’s accumulator.
  Decoding must return fresh mutable state that behaves like the saved
  state in later calls. Do not rely on object identity or on earlier calls.
  Fitzroy does not call this codec in runs without checkpoints.
  """
  fun schema(): String
    """
    Return a stable, nonempty name for this state type and format revision.
    Change the name when the encoded format changes.
    """

  fun encode(state: box->S, writer: buffered.Writer): Array[ByteSeq] val ?
    """
    Encode a read-only view of state and return the buffers in order.
    Each call gets an empty writer. Return at most 64 buffers totaling at
    most 1 MiB. Empty buffers count toward the 64-buffer limit. An empty
    encoding represents one state value. Raise an error on failure.
    """

  fun decode(data: Array[U8] val): S ?
    """
    Read one complete encoding and return fresh mutable state. Reject
    malformed data and extra bytes.
    """
