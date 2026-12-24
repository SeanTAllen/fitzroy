class val Pipeline[A: Any val]
  """
  A reusable pipeline with output type A. Adding a sink leaves this
  pipeline available for another application.
  """
  let _name: String
  let _input: TCPSourceConfig[A]

  new val _create(name: String, input: TCPSourceConfig[A]) =>
    _name = name
    _input = input

  fun to_sink(output: TCPSinkConfig[A]): Application =>
    """
    Complete an application with this sink. The pipeline stays reusable.
    """
    Application._create(_Direct[A](_name, _input, output))
