class val Application
  """
  A complete pipeline. You can run the same application more than once.
  Each run uses independent connections.
  """
  let _start: _Launch

  new val _create(start: _Launch) => _start = start

  fun _launch(env: Env, name: String) => _start(env, name)
