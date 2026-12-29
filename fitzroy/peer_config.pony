primitive ZeroPeerPort
  """
  MakePeerConfig.connect returns this error for port zero.
  """
  fun string(): String iso^ =>
    """
    Return a description of the error.
    """
    "peer port must be nonzero".clone()

class val PeerConfig
  """
  Select one role in a pair of recoverable workers on the same host.
  Use MakePeerConfig to create this value. Give each worker a separate
  checkpoint directory and the same revision and checkpoint interval.
  """
  let _listen: Bool
  let _port: U16

  new val _create(listen': Bool, port': U16) =>
    _listen = listen'
    _port = port'

  fun _is_listener(): Bool => _listen
  fun _peer_port(): U16 => _port

primitive MakePeerConfig
  """
  Configure the peer connection for Fitzroy.build_recoverable_application
  or Fitzroy.build_committed_pair.
  """
  fun listen(port: U16): PeerConfig =>
    """
    Own the sink and accept one peer on 127.0.0.1. Port zero requests an
    available port. Read the selected port from the peer line on stdout.
    """
    PeerConfig._create(true, port)

  fun connect(port: U16): (PeerConfig | ZeroPeerPort) =>
    """
    Own the replay source and connect to the listener on 127.0.0.1.
    Use the port that the listening worker reports.
    """
    if port == 0 then ZeroPeerPort else PeerConfig._create(false, port) end
