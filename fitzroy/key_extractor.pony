interface val KeyExtractor[A: Any val]
  """
  Select the state for an input. Fitzroy compares the exact bytes of the
  returned strings. Use the same key for inputs that share state.
  """
  fun apply(input: A): String
    """
    Return the key for this input.
    """

// Each stage owns its table. Both branches of a merge share one table
// and must select the same key even if their prefixes differ in length.
primitive _CollectKey[A: Any val] is KeyExtractor[A]
  fun apply(input: A): String => value()
  fun value(): String => "collect-key-0"
