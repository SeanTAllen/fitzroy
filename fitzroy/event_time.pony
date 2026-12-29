interface val EventTime[A: Any val]
  """
  Declare this interface on a source handler to check its event time
  method at compile time. Windowed pipelines also recognize the same
  method on handlers that omit the declaration.
  """
  fun event_time_ns(input: A): U64
    """
    Return the timestamp in nanoseconds for this decoded frame.
    """
