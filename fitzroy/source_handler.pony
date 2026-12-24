interface val SourceHandler[A: Any val]
  """
  Decode one complete frame body, including a zero-length body. Raise an
  error to terminate the run if the body is invalid.
  """
  fun decode(data: Array[U8] val): A ?
    """
    Convert one frame body to an application value.
    """
