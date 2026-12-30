class val WorkerConfig
  """
  Run two copies of the same application on this host. Give both copies
  the same nonempty revision. Change the revision when a callback changes
  its behavior. Fitzroy assigns the stages to the two workers
  automatically.
  """
  let _listen: Bool
  let _revision: String
  let _port: U16

  new val listen(revision: String, port: U16) =>
    """
    Accept one peer on 127.0.0.1 and own all sinks. Port zero requests
    an available port. Read the selected port from the peer line on stdout.
    """
    _listen = true
    _revision = revision
    _port = port

  new val connect(revision: String, port: U16) =>
    """
    Connect to the listening worker on 127.0.0.1 and own the source.
    For a merge, own the left source. The listening worker owns
    the right source. The peer port must be nonzero.
    """
    _listen = false
    _revision = revision
    _port = port

  fun _start(
    env: Env,
    name: String,
    app: Application[Plain],
    status: (U16 | None) = None)
  =>
    let label = app._label(name)
    if (not _listen) and (_port == 0) then
      _fail(env, label, "peer port must be nonzero")
      return
    end
    match \exhaustive\ app._job(name, _revision)
    | let reason: String => _fail(env, label, reason)
    | let job: _Job =>
      try
        if _listen then
          let routes = job.routes
          let receiver = recover iso routes.receiver(routes.preferred())? end
          _Accept(env, label, job, _port, consume receiver, status)
        else
          let sender = recover iso _PlainInput.connect(job)? end
          _Run.connect(env, label, job, _port, consume sender, status)
        end
      else
        _fail(env, label, "cannot bind worker")
      end
    end

  fun _merge(
    env: Env,
    name: String,
    app: MergedApplication[Plain],
    status: (U16 | None) = None)
  =>
    if (not _listen) and (_port == 0) then
      _fail(env, name, "peer port must be nonzero")
      return
    end
    match \exhaustive\ app._job(name, _revision)
    | let reason: String => _fail(env, name, reason)
    | let job: _MergeJob =>
      let label: String val =
        name + " / " + job.endpoints.source + " + " + job.right.source
      try
        if _listen then
          let heads = recover iso job.receiver()? end
          _Accept.merged(env, label, job, _port, consume heads, status)
        else
          let input = recover iso _PlainInput.merged(job)? end
          _Run.connect(
            env, label + " / left", job, _port, consume input, status)
        end
      else
        _fail(env, name, "cannot bind worker")
      end
    end

  fun _fail(env: Env, name: String, reason: String) =>
    env.err.print(name + " / config / " + reason)
    env.exitcode(1)
