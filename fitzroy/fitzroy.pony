"""
Build an immutable stream processing application in Pony. A TCP source
decodes one value per frame. Stateless stages can emit zero or more
values per input. Keyed stages update a separate state for each key.
The sink encodes each final result for an independent TCP receiver.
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

  fun build_application(
    env: Env,
    name: String,
    app: Application,
    worker: (WorkerConfig | None) = None)
  =>
    """
    Start a local run or one side of a two-worker run. The input owner
    reports its listening address and readiness on stdout. Each worker
    reports the final input count on success. On failure the worker stops,
    reports the phase on stderr and sets a nonzero process exit code.
    """
    match \exhaustive\ worker
    | None => app._launch(env, name)
    | let config: WorkerConfig => config._start(env, name, app)
    end
