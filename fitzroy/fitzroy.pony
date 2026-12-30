"""
Build an immutable stream processing application in Pony. A TCP source
decodes one value per frame. Stateless stages can emit zero or more
values per input. Keyed stages update a separate state for each key.
Use collect for one global key or local_collect for one key per worker.
Use one or more TCP sinks for plain input. Send replay results to one
TCP sink or commit them to a Fitzroy receiver.
"""
use files = "files"

primitive Fitzroy
  """
  Start a plain TCP pipeline with source. Finish with Pipeline.to_sink
  or Fitzroy.to_sinks and run on one or two workers with build_application.
  To merge two keyed inputs, use MergedPipeline.to_sink or
  MergedPipeline.to_sinks. Call build_merged_application with a WorkerConfig
  for two workers or omit it for one worker.

  Start a replayable pipeline with replay_source. Use Pipeline.to_sink
  and build_recoverable_application for durable checkpoints and recovery.
  For replay with a Fitzroy receiver, use to_committed_sink and either
  build_committed_application for one worker or build_committed_pair for two.
  """
  fun ephemeral_windows(trigger_range: U64, post_trigger_range: U64)
    : EphemeralWindowsBuilder
  =>
    """
    Start a window at the first watermark for each key. Trigger when
    the elapsed time exceeds trigger_range. Release a triggered key
    when a check finds that the elapsed time has reached the sum of
    both ranges. Plain TCP checks keys on a timer and flushes on idle.
    Replay checks a key only on updates to that key and at END. Supply
    an EventTime decoder and a StateCodec for replay. Both modes close
    all windows and release all keys at the end of input.

    Supply both ranges in nanoseconds. The trigger range must be
    positive. The trigger range plus any delay cannot exceed
    U64.max_value() / 2. The post-trigger range can be zero.
    """
    EphemeralWindowsBuilder._create(trigger_range, post_trigger_range)

  fun count_windows(count: USize): CountWindowsBuilder =>
    """
    Group up to count updates per key on one worker. Supply a positive
    count. For plain TCP, the worker schedules a sweep five seconds after
    it starts reading and five seconds after each sweep finishes.
    Each sweep closes partial groups. Pending work can delay it.

    For replay, supply an EventTime decoder and pass a StateCodec to
    to_window. Only END closes partial groups during replay.
    """
    CountWindowsBuilder._create(count)

  fun range_windows(range: U64): RangeWindowsBuilder =>
    """
    Build event-time windows on one worker. Replay requires an aligned
    range, an EventTime decoder and a state codec.
    Supply a positive duration in nanoseconds up to U64.max_value() / 4.
    The slide defaults to the range and the delay defaults to zero.
    By default Fitzroy drops late events. Use with_late_data_policy
    on the returned builder to select another policy.
    """
    RangeWindowsBuilder._create(range, range, 0)

  fun source[A: Any val](
    name: String,
    config: TCPSourceConfig[A])
    : Pipeline[A, Plain]
  =>
    """
    Start a plain TCP pipeline with this input. Fitzroy identifies the
    source by name in run diagnostics. A merge lists the left source
    first and identifies each input by side.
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
    build_recoverable_application, build_recoverable_application_with_status,
    build_committed_application, build_committed_application_with_status,
    build_committed_pair or build_committed_pair_with_status.
    """
    Pipeline[A, Replayable]._create_replay(name, config)

  fun to_sinks[A: Any val](
    pipeline: Pipeline[A, Plain],
    first: TCPSinkConfig[A],
    rest: Array[TCPSinkConfig[A]] val)
    : Application[Plain]
  =>
    """
    Send each result to every TCP sink. Pass an empty array for one
    sink. Each entry opens a separate connection. A failure stops
    the run and can leave some receivers with more data than others.
    """
    pipeline._to_sinks(first, rest)

  fun build_merged_application(
    env: Env,
    name: String,
    app: MergedApplication[Plain],
    worker: (WorkerConfig | None) = None)
  =>
    """
    Run two keyed TCP inputs. For two workers, the connector owns
    the left source. The listener owns the right source, the shared
    stage and all sinks. Omit worker for a local run. Both ports must bind
    before either input can send work to the shared stage. Each input
    takes one connection. After both reach EOF, drain all sinks and
    report the total number of frames. The connector reports only
    the left count. A failure stops both inputs.
    """
    match \exhaustive\ worker
    | None => app._launch(env, name)
    | let config: WorkerConfig => config._merge(env, name, app)
    end

  fun build_merged_application_with_status(
    env: Env,
    name: String,
    app: MergedApplication[Plain],
    status_port: U16,
    worker: (WorkerConfig | None) = None)
  =>
    """
    Run two inputs as in build_merged_application. Use the loopback
    queries from build_application_with_status. Either worker can enable
    status. Choose a port distinct from both sources, all sinks and the
    peer. Zero requests an available port.

    Status numbers computations from one in left, right and shared order.
    The connector owns the left stages. The listener owns the right and
    shared stages. Each input appears in the source list when it binds.
    Local sources with the same name use slots zero and one in that order.

    A local worker reports processing when either input can run. The
    listener reports processing when it can accept transfers. The connector
    waits for its sender. Counts include idle inputs and each shared stage
    appears once. Processing ends when the worker starts to drain.
    """
    match \exhaustive\ worker
    | None => app._launch(env, name, status_port)
    | let config: WorkerConfig => config._merge(env, name, app, status_port)
    end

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

  fun build_application_with_status(
    env: Env,
    name: String,
    app: Application[Plain],
    status_port: U16,
    worker: (WorkerConfig | None) = None)
  =>
    """
    Run a plain TCP application with a loopback cluster status listener.
    Use a separate port number from the source, sinks and peer. Zero
    requests an available port. Read the status address from stdout.
    A conflict with a configured port stops startup.

    Send one query per connection. Cluster status reports this worker's
    processing phase and configured membership. It does not check whether
    the other worker is alive. A source ID query lists this worker's
    source slot from the time the source binds through drain.
    Partition queries list or count the steps in each stage
    assigned to this worker. Use the stage position to identify a step.
    The state entity count query reports how many keys each local
    stateful step holds when the worker handles the query.
    """
    match \exhaustive\ worker
    | None => app._launch(env, name, status_port)
    | let config: WorkerConfig => config._start(env, name, app, status_port)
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

  fun build_recoverable_application_with_status(
    env: Env,
    name: String,
    app: Application[Replayable],
    checkpoint: CheckpointConfig,
    status_port: U16,
    peer: (PeerConfig | None) = None)
  =>
    """
    Run a recoverable worker with a loopback status listener. Use zero for
    an available port or choose a port distinct from the source, sink and
    peer ports. A conflict stops startup.

    A local worker binds the listener after restore and before it connects
    to the sink. For a pair, use a separate directory for each worker and
    pass the same peer setting as for build_recoverable_application.
    Either worker can enable status. It binds the listener before opening
    the peer connection. The worker prints the status address first.

    Use the same queries as for build_application_with_status. Until the
    worker has a recovered session, it closes a key count query without
    a reply. You can count restored keys before a sender connects. During
    processing the count includes changes since the last checkpoint.
    """
    match \exhaustive\ peer
    | None => app._launch_recoverable(env, name, checkpoint, status_port)
    | let config: PeerConfig =>
      _CoordinatedLaunch(
        env, name, app, checkpoint, config where status = status_port)
    end

  fun verify_checkpoint(
    env: Env,
    name: String,
    app: Application[Replayable],
    checkpoint: CheckpointConfig)
  =>
    """
    Check the published image of a stopped single worker with a raw sink.
    Use the same application, name, revision and stream ID as the worker.
    The command locks the existing store and restores current with the
    application codecs. It ignores pending and opens no network connections.

    Verification calls application code before checking the digest.
    Use deterministic callbacks without external side effects even on
    malformed input. Reserve POSIX stdout and the process exit code for
    this command. Keep redirected output outside the store. Drain stdout
    and stderr concurrently through EOF.
    Run this command alone. It can return before verification finishes.
    On success it prints checkpoint POSITION MARKER DIGEST. POSITION
    counts completed input frames. MARKER is finalized if the checkpoint
    records the final window flush. Otherwise it is no-marker.
    DIGEST is the image digest in lowercase hexadecimal. Check the process
    exit status even after output. Errors go to stderr and set exit code 1.

    A successful check cannot establish freshness, availability of later
    input or whether the worker can start.
    """
    _VerifyCommand(env, name, app, checkpoint)

  fun archive_checkpoint(
    env: Env,
    name: String,
    app: Application[Replayable],
    archive: files.FilePath,
    revision: String,
    incoming: String)
  =>
    """
    Publish a staged copy of a single worker checkpoint with a raw sink.
    The archive root must contain an empty archive.id. Give the incoming
    directory a name of .incoming. and eight ASCII letters or digits.
    Pass that name alone. Finish the transfer and sync and close current
    before calling this command. Include only current and an empty lock.
    Create fresh private files without external hard links. Keep published
    generations unchanged. Exclude other writers during publication.

    Use the worker's application, name, revision and stream ID. Grant
    the file capabilities that CheckpointConfig lists. The lock files
    must be writable. Follow the callback and process requirements of
    verify_checkpoint. Verification can run callbacks before the digest
    check. Keep redirected output outside the archive. Run this command
    alone and drain stdout and stderr through EOF. Check the exit status.
    Success prints saved or unchanged followed by the position, window
    marker and digest. An unchanged image leaves the staging directory
    in place. A failure can occur after rename. Check the archive before
    retrying. Keep the complete input even after a worker acknowledges it.
    """
    _ArchiveCommand(env, name, app, archive, revision, incoming)

  fun to_committed_sink[A: Any val](
    pipeline: Pipeline[A, Replayable],
    codec: Codec[A],
    receiver_id: String)
    : CommittedApplication
  =>
    """
    Finish a replayable pipeline with committed output for one or two
    workers. Use one worker for windows. On a nonempty stream, END
    commits final window results in a separate interval at the last
    input position. In a pair, the listener connects to the receiver.
    Supply the ID from receiver init. Fitzroy saves that ID and the
    output codec schema in the saved job description. Each result produces
    one record even when the codec returns no bytes. Each encoding must
    fit in 1 MiB across at most 64 buffers, including empty buffers.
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

    Fitzroy acknowledges input checkpoints after the receiver
    confirms the commit. A final window commit can still fail after
    the last acknowledgment. Fitzroy sends no extra acknowledgment.

    Recovery covers process crashes on a trusted host. The
    guarantee ends at the receiver ledger. Check the exit status of all
    three processes. The worker reports failures on stderr and sets a
    nonzero exit code.
    """
    _committed(env, name, app, checkpoint, lineage, receiver_port, None)

  fun build_committed_application_with_status(
    env: Env,
    name: String,
    app: CommittedApplication,
    checkpoint: CheckpointConfig,
    lineage: String,
    receiver_port: U16,
    status_port: U16)
  =>
    """
    Run one worker as in build_committed_application. Bind a loopback
    status listener before opening the worker store or contacting the
    receiver. Use zero for an available status port or choose a port
    distinct from the source and receiver ports. A conflict stops startup.

    Use the queries from build_application_with_status. The worker prints
    the status address first. Until it resolves recovery with the receiver,
    it closes a key count query without a reply. After recovery the count
    includes changes since the last commit. Read the receiver ledger to
    check which results the receiver committed.
    """
    _committed(env, name, app, checkpoint, lineage, receiver_port, status_port)

  fun _committed(
    env: Env,
    name: String,
    app: CommittedApplication,
    checkpoint: CheckpointConfig,
    lineage: String,
    receiver_port: U16,
    status: (U16 | None))
  =>
    let label = app._label(name)
    match \exhaustive\
      app._prepare(name, checkpoint._revision(), lineage, receiver_port)
    | (let spec: _CommittedSpec, let config: _Endpoints, let id: _Bytes) =>
      let listener =
        match status
        | let port: U16 => (port, app._partitions())
        end
      _Run.committed(
        env,
        label,
        config,
        checkpoint._directory(),
        spec,
        id,
        checkpoint._every_frames() where status = listener)
    | let err: String =>
      env.err.print(label + " / config / " + err)
      env.exitcode(1)
    end

  fun init_committed_connector(
    env: Env,
    name: String,
    app: CommittedApplication,
    directory: files.FilePath,
    revision: String)
  =>
    """
    Provision the worker that owns the replay source. Supply an existing,
    empty private directory. Run once from Main. Reserve POSIX stdout and
    the exit code for this command. Drain stdout during the call. On exit
    code zero, save the 32 lowercase hexadecimal digits from the output
    line outside both worker directories. This is the shared cluster ID.

    Use the same application, name and revision on both workers. Register
    all custom stream types with CommittedApplication.with_codec first.
    You can repeat initialization to retrieve the ID before the first
    launch attempt. After that, restart with build_committed_pair.
    """
    _PairCommand.init(env, name, app, directory, revision, None)

  fun init_committed_listener(
    env: Env,
    name: String,
    app: CommittedApplication,
    directory: files.FilePath,
    revision: String,
    cluster_id: String)
  =>
    """
    Provision the worker that commits to the receiver. Use a separate,
    empty private directory and the ID from init_committed_connector.
    Follow the same stdout and retry rules as the connector. Check for
    exit code zero and the same cluster ID on stdout.

    Neither initialization command contacts the receiver. Launch also
    checks that the settings and codec schemas fit the 1 MiB limit for
    the description the workers exchange.
    """
    _PairCommand.init(env, name, app, directory, revision, cluster_id)

  fun build_committed_pair(
    env: Env,
    name: String,
    app: CommittedApplication,
    checkpoint: CheckpointConfig,
    cluster_id: String,
    receiver_port: U16,
    peer: PeerConfig)
  =>
    """
    Run one worker of a pair on a trusted host. Start the receiver first.
    Use its port on 127.0.0.1 and the same checkpoint interval, revision
    and cluster ID on both workers. Use each worker's own directory.
    Reserve POSIX stdout and the exit code. Drain stdout during the run.

    Launch the listener with MakePeerConfig.listen. Use the port from its
    peer line in MakePeerConfig.connect for the connector. Start the
    replay sender at the address in the connector's listening line.
    Both workers report records N with the confirmed input position.
    Check the exit status of all four processes. On failure, stop and
    reap the remaining processes before restart. The listener can wait
    indefinitely if the connector fails before it connects.

    Recovery covers process crashes. The guarantee ends at the receiver
    ledger. Keep the two worker directories and the receiver directory
    together across restarts.
    """
    _PairCommand.run(
      env, name, app, checkpoint, cluster_id, receiver_port, peer)

  fun build_committed_pair_with_status(
    env: Env,
    name: String,
    app: CommittedApplication,
    checkpoint: CheckpointConfig,
    cluster_id: String,
    receiver_port: U16,
    peer: PeerConfig,
    status_port: U16)
  =>
    """
    Run one side of a committed pair as in build_committed_pair. Either
    worker can enable status. Use zero for an available loopback port or
    choose a port distinct from the peer, receiver and source ports.
    The worker binds status and prints its address before opening the
    store. A port conflict stops startup.

    Use the queries from build_application_with_status. Each worker
    closes key count queries without a reply until it resolves recovery.
    Wait for the connector to print its input address before you query
    restored counts on both workers. Counts include changes since the
    last commit.

    The listener reports processing once it can accept transfers after
    recovery. The connector reports processing when the sender is ready.
    Each worker reports false when it starts to drain.
    """
    _PairCommand.run(
      env, name, app, checkpoint, cluster_id, receiver_port, peer, status_port)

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
