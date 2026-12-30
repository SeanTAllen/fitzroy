primitive _CoordinatedLaunch
  fun apply(
    env: Env,
    name: String,
    app: Application[Replayable],
    checkpoint: CheckpointConfig,
    peer: PeerConfig,
    cut: (USize | None) = None,
    hooks: (_CoordStoreHooks iso | None) = None,
    status: (U16 | None) = None)
  =>
    let label = app._label(name)
    let role =
      if peer._is_listener() then _CoordListenerRole
      else _CoordConnectorRole
      end
    let port = peer._peer_port()
    let dir = checkpoint._directory()
    let every = checkpoint._every_frames()
    (let job, let spec) =
      match \exhaustive\
        app._coordinated_bundle(name, checkpoint._revision(), role, every, cut)
      | (let j: _CoordinatedJob, let s: _CoordinatedSpec) => (j, s)
      | let reason: String =>
        env.err.print(label + " / config / " + reason)
        env.exitcode(1)
        return
      end
    let failure =
      match \exhaustive\ role
      | _CoordConnectorRole =>
        match \exhaustive\
          _OpenConnectorSession(dir, spec, every where hooks = consume hooks)
        | let sender: _ConnectorSession iso =>
          _Run.coordinated(env, label, job, port, consume sender, status)
          return
        | let err: String => err
        end
      | _CoordListenerRole =>
        match \exhaustive\
          _OpenListenerSession(dir, spec where hooks = consume hooks)
        | let receiver: _ListenerSession iso =>
          _Accept.coordinated(
            env, label, job, port, consume receiver, status)
          return
        | let err: String => err
        end
      end
    env.err.print(label + " / " + failure)
    env.exitcode(1)
