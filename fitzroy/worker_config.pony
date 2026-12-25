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
    Accept one peer on 127.0.0.1 and own the sink. Port zero requests
    an available port. Read the selected port from the peer line on stdout.
    """
    _listen = true
    _revision = revision
    _port = port

  new val connect(revision: String, port: U16) =>
    """
    Connect to the listening worker on 127.0.0.1 and own the source.
    The peer port must be nonzero.
    """
    _listen = false
    _revision = revision
    _port = port

  fun _start(env: Env, name: String, app: Application[Plain]) =>
    let label = app._label(name)
    if (not _listen) and (_port == 0) then
      _fail(env, label, "peer port must be nonzero")
      return
    end
    match \exhaustive\ app._job(name, _revision)
    | let reason: String => _fail(env, label, reason)
    | let job: _Job =>
      let routes = job.routes
      let index = routes.preferred()
      try
        if _listen then
          let receiver = recover iso routes.receiver(index)? end
          _Accept(env, label, job, _port, consume receiver)
        else
          let sender = recover iso routes.sender(index)? end
          _Run.connect(env, label, job, _port, consume sender)
        end
      else
        _fail(env, label, "cannot bind worker")
      end
    end

  fun _fail(env: Env, name: String, reason: String) =>
    env.err.print(name + " / config / " + reason)
    env.exitcode(1)
