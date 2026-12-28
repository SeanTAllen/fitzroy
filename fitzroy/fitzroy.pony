"""
Build an immutable stream processing application in Pony. A TCP source
decodes one value per frame. Stateless stages can emit zero or more
values per input. Keyed stages update a separate state for each key.
The sink encodes each final result for an independent TCP receiver.
"""
use files = "files"

primitive Fitzroy
  """
  Start a plain TCP pipeline with source and run it locally or across two
  workers with build_application. Start a replayable pipeline with
  replay_source and run it on one or two workers with durable checkpointing and
  recovery using build_recoverable_application. Finish any pipeline with
  Pipeline.to_sink. For local replay with a cooperating Fitzroy receiver,
  use to_committed_sink and build_committed_application instead.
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
    build_recoverable_application or build_committed_application.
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

  fun to_committed_sink[A: Any val](
    pipeline: Pipeline[A, Replayable],
    codec: Codec[A],
    receiver_id: String)
    : CommittedApplication
  =>
    """
    Finish a replayable pipeline with a local committed sink. Supply the
    ID from receiver init. Fitzroy saves that ID and the output codec
    schema in the saved job description. Each result produces one record,
    even when the codec returns no bytes. Each encoding must fit in 1 MiB
    across at most 64 buffers, including empty buffers.
    """
    pipeline._committed(codec, receiver_id)

  fun init_committed_application(
    env: Env,
    name: String,
    app: CommittedApplication,
    directory: files.FilePath,
    revision: String)
  =>
    """
    Provision an existing, empty private worker directory. Keep input,
    logs and redirected output outside it. Use the same name, revision
    and application on every restart. Verify the receiver ID separately.
    This call does not contact the receiver.

    Run once from Main. Reserve POSIX stdout and the exit code for this
    command. Drain stdout during the call. Fitzroy writes the worker
    lineage as 32 lowercase hexadecimal digits and a newline. Check for
    exit code zero and save the lineage outside the directory before you
    launch the worker. Before the first launch attempt you can repeat
    initialization to recover the published lineage. After any launch
    attempt, use build_committed_application with the saved lineage.
    """
    let output =
      try _CommandStdout(env.root, "worker")?
      else
        env.err.print(app._label(name) + " / worker / stdout / open failed")
        env.exitcode(1)
        return
      end
    match app._provision(name, directory, revision, consume output)
    | let err: String =>
      env.err.print(app._label(name) + " / " + err)
      env.exitcode(1)
    end

  fun build_committed_application(
    env: Env,
    name: String,
    app: CommittedApplication,
    checkpoint: CheckpointConfig,
    lineage: String,
    receiver_port: U16)
  =>
    """
    Run one provisioned worker with its saved lineage. Start the receiver
    first and supply its port on 127.0.0.1. Fitzroy restores the worker
    and resolves any outstanding decision before it opens the source.
    Connect the replay sender when the worker prints listening.

    Fitzroy acknowledges each checkpoint after the receiver confirms
    the commit. Recovery covers process crashes on a trusted host. The
    guarantee ends at the receiver ledger. Check the exit status of all
    three processes. The worker reports failures on stderr and sets a
    nonzero exit code.
    """
    let label = app._label(name)
    match \exhaustive\
      app._prepare(name, checkpoint._revision(), lineage, receiver_port)
    | (let spec: _CommittedSpec, let config: _Endpoints, let id: _Bytes) =>
      _Run.committed(
        env,
        label,
        config,
        checkpoint._directory(),
        spec,
        id,
        checkpoint._every_frames())
    | let err: String =>
      env.err.print(label + " / config / " + err)
      env.exitcode(1)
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
