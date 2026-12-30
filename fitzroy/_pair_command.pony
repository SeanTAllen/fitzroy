use files = "files"

primitive _PairCommand
  fun init(
    env: Env,
    name: String,
    app: CommittedApplication,
    directory: files.FilePath,
    revision: String,
    cluster_id: (String | None))
  =>
    let label = app._label(name)
    let out: _ReceiverStdout =
      try _CommandStdout(env.root, "worker")?
      else
        report(env, label, "worker / stdout / open failed")
        return
      end
    let failure =
      match \exhaustive\ provision(name, app, directory, revision, cluster_id)
      | _StoreLocked => "checkpoint / storage / store locked"
      | let reason: String => reason
      | let id: _Bytes => out.write([_ReceiverHex(id); "\n"])
      end
    report(env, label, out.finish(failure))

  fun provision(
    name: String,
    app: CommittedApplication,
    directory: files.FilePath,
    revision: String,
    cluster_id: (String | None))
    : (_Bytes | _StoreLocked | String)
  =>
    let role: _CoordRole =
      if cluster_id is None then _CoordConnectorRole else _CoordListenerRole end
    let identity =
      match \exhaustive\
        app._pair_identity(name, revision, role, app._registrations())
      | let problem: String => return "config / " + problem
      | let saved: _PairIdentity => saved
      end
    match \exhaustive\ cluster_id
    | None => _PairStorage.init_connector(directory, identity)
    | let text: String =>
      let id =
        try _ParseId(text)?
        else return "config / invalid cluster ID"
        end
      _PairStorage.init_listener(directory, identity, id)
    end

  fun run(
    env: Env,
    name: String,
    app: CommittedApplication,
    checkpoint: CheckpointConfig,
    cluster_id: String,
    receiver_port: U16,
    peer: PeerConfig,
    status: (U16 | None) = None)
  =>
    let label = app._label(name)
    let cluster =
      try _ParseId(cluster_id)?
      else
        report(env, label, "config / invalid cluster ID")
        return
      end
    let role: _CoordRole =
      if peer._is_listener() then _CoordListenerRole
      else _CoordConnectorRole
      end
    (let spec, let queries) =
      match \exhaustive\
        app._coordinated(
          name,
          checkpoint._revision(),
          role,
          checkpoint._every_frames(),
          receiver_port,
          app._registrations()
          where status = status)
      | let setup: _PairSetup => setup
      | let problem: String =>
        report(env, label, "config / " + problem)
        return
      end
    let out =
      try _CommandStdout(env.root, "worker")?
      else
        report(env, label, "worker / stdout / open failed")
        return
      end
    _RunPair(
      env,
      label,
      checkpoint._directory(),
      spec,
      cluster,
      peer._peer_port(),
      consume out,
      queries)

  fun report(env: Env, label: String, failure: (String | None)) =>
    match failure
    | let reason: String =>
      env.err.print(label + " / " + reason)
      env.exitcode(1)
    end
