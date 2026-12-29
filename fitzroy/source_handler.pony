interface val SourceHandler[A: Any val]
  """
  Decode one complete frame body, including a zero-length body. Raise an
  error to terminate the run if the body is invalid.

  For a windowed pipeline, implement EventTime[A] to supply the
  timestamp in nanoseconds. Replay requires this method. A plain TCP
  pipeline uses the wall clock at decode if the method is absent.
  """
  fun decode(data: Array[U8] val): A ?
    """
    Convert one frame body to an application value.
    """
