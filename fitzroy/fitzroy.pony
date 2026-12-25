"""
Build an immutable stream processing application in Pony. A TCP source
decodes one value per frame. Stateless stages can emit zero or more
values per input. Keyed stages update a separate state for each key.
The sink encodes each final result for an independent TCP receiver.
"""
primitive Fitzroy
  """
  Start a plain TCP pipeline with source and run it locally or across two
  workers with build_application. Start a replayable pipeline with
  replay_source and run it on one worker with durable checkpointing and
  recovery using build_recoverable_application. Finish any pipeline with
  Pipeline.to_sink.
  """
  fun source[A: Any val](
    name: String,
    config: TCPSourceConfig[A])
    : Pipeline[A, Plain]
  =>
    """
    Start a plain TCP pipeline with this input. Fitzroy identifies the
    source by name in diagnostics.
    """
    Pipeline[A, Plain]._create(name, config)

  fun replay_source[A: Any val](
    name: String,
    config: ReplaySourceConfig[A])
    : Pipeline[A, Replayable]
  =>
    """
    Start a replayable TCP pipeline with this input. Fitzroy records name in
    diagnostics and in the saved checkpoint description. Changing name
    invalidates existing checkpoints. Launch the completed application with
    build_recoverable_application.
    """
    Pipeline[A, Replayable]._create_replay(name, config)

  fun build_application(
    env: Env,
    name: String,
    app: Application[Plain],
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

  fun build_recoverable_application(
    env: Env,
    name: String,
    app: Application[Replayable],
    checkpoint: CheckpointConfig)
  =>
    """
    Start a single-worker run with durable checkpointing and recovery. The
    worker restores any existing checkpoint in checkpoint's directory before
    connecting to the sink or accepting the replay sender. It reports its
    listening address and readiness on stdout. On success, it reports the
    cumulative input count (including restored frames) on stdout. On replay
    after a crash, Fitzroy can emit results again when it sent them after the
    last checkpoint. On failure the worker stops, reports the phase on stderr,
    and sets a nonzero process exit code.
    """
    app._launch_recoverable(env, name, checkpoint)
