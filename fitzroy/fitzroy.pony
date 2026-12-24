"""
Build an immutable stream processing application in Pony. A TCP source
decodes one value per frame. Optional keyed stages update their state
and pass each result to the next stage. The sink encodes the final
result and sends it to an independent TCP receiver.
"""
primitive Fitzroy
  """
  Start a pipeline with source, finish it with Pipeline.to_sink and run
  the resulting Application with build_application.
  """
  fun source[A: Any val](
    name: String,
    config: TCPSourceConfig[A])
    : Pipeline[A]
  =>
    """
    Start a pipeline with this input. Fitzroy identifies the source by
    name in diagnostics.
    """
    Pipeline[A]._create(name, config)

  fun build_application(env: Env, name: String, app: Application) =>
    """
    Start a fresh run. The worker reports its listening address, readiness
    and final record count on stdout. On failure, the worker stops the run,
    reports the phase on stderr and sets a nonzero process exit code.
    """
    app._launch(env, name)
