interface val SourceHandler[A: Any val]
  """
  Decode one complete frame body, including a zero-length body. Raise an
  error to terminate the run if the body is invalid.

  For a windowed pipeline, implement EventTime[A] to supply the
  timestamp in nanoseconds. Otherwise Fitzroy uses the wall clock
  when it decodes the frame.
  """
  fun decode(data: Array[U8] val): A ?
    """
    Convert one frame body to an application value.
    """
