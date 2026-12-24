interface val StateComputation[A: Any val, B: Any val, S: Any ref]
  """
  Update the state for one key. Each successful call returns one value.
  Each stage has its own state for the duration of a run.
  """
  fun name(): String
    """
    Identify this computation in diagnostics.
    """

  fun initial_state(): S
    """
    Create fresh state for each new key that the stage accepts.
    """

  fun apply(input: A, state: S): B ?
    """
    Process one input. An error stops the run. Fitzroy does not undo
    changes to the state.
    """
