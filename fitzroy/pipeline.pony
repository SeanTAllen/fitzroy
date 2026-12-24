class val Pipeline[A: Any val]
  """
  A reusable pipeline with output type A. Adding a sink leaves this
  pipeline available for another application.
  """
  let _name: String
  let _path: _Path[A]

  new val _create(name: String, input: TCPSourceConfig[A]) =>
    _name = name
    _path = _Start[A](input)

  new val _from(name: String, path: _Path[A]) =>
    _name = name
    _path = path

  fun key_by(key: KeyExtractor[A]): KeyedPipeline[A] =>
    """
    Select a key for the next state computation.
    """
    KeyedPipeline[A]._create(_name, _path, key)

  fun to_sink(output: TCPSinkConfig[A]): Application =>
    """
    Complete an application with this sink. The pipeline stays reusable.
    """
    Application._create(_Direct[A](_name, _path, output))
