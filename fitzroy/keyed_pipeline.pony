class val KeyedPipeline[A: Any val]
  """
  A pipeline that needs a state computation for the selected key.
  """
  let _name: String
  let _path: _Path[A]
  let _key: KeyExtractor[A]

  new val _create(name: String, path: _Path[A], key: KeyExtractor[A]) =>
    _name = name
    _path = path
    _key = key

  fun to[B: Any val, S: Any ref](
    computation: StateComputation[A, B, S],
    max_keys: USize,
    state_codec: (StateCodec[S] | None) = None)
    : Pipeline[B]
  =>
    """
    Add a stage with room for max_keys distinct keys. Zero prevents
    startup. At capacity, an existing key still works. A new key stops
    the run before the stage creates state for it. Supply state_codec
    to encode and restore this stage's state for checkpoints. Fitzroy
    does not call state_codec in runs without checkpoints.
    """
    Pipeline[B]._from(
      _name, _Via[A, B, S](_path, _key, computation, max_keys, state_codec))
