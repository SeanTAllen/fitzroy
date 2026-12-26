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
  replay_source and run it on one or two workers with durable checkpointing and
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
    checkpoint: CheckpointConfig,
    peer: (PeerConfig | None) = None)
  =>
    """
    Start a recoverable run. Omit peer for a local run. For two workers,
    use MakePeerConfig.listen on the sink worker and MakePeerConfig.connect
    on the source worker. Use a separate directory for each worker.

    Fitzroy restores the checkpoint before it connects to the sink or
    accepts the replay sender. The input owner reports its listening
    address and readiness on stdout. Each worker reports the cumulative
    input count on success. Replay can repeat output after a crash. On
    failure the worker reports the phase on stderr and sets a nonzero
    process exit code.
    """
    match \exhaustive\ peer
    | None => app._launch_recoverable(env, name, checkpoint)
    | let config: PeerConfig =>
      _CoordinatedLaunch(env, name, app, checkpoint, config)
    end

  fun run_receiver(env: Env) =>
    """
    Run the receiver command once from Main with the process environment.
    Use init to provision a ledger, serve to accept one worker on loopback
    or read to print a snapshot. See examples/receiver for the arguments.

    The read and serve commands run asynchronously. Reserve the exit code
    and POSIX stdout for the receiver. It writes directly to stdout and
    reports errors through env.err and env.exitcode. Drain stdout while
    the command runs. A blocked write can stall it. Use the listening
    address immediately. Check the exit status before you accept the
    final result.
    """
    _ReceiverCLI(env)
