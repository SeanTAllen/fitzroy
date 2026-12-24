interface val KeyExtractor[A: Any val]
  """
  Select the state for an input. Fitzroy compares the exact bytes of the
  returned strings. Use the same key for inputs that share state.
  """
  fun apply(input: A): String
    """
    Return the key for this input.
    """
