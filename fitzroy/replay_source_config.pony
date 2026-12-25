class val ReplaySourceConfig[A: Any val]
  """
  Listen at a numeric IP address for a cooperating replay sender. Port zero
  requests an available port. The replay protocol frames each record body up
  to 1 MiB. The stream_id identifies the logical input stream in RESUME
  messages and in the saved checkpoint description.
  """
  let _handler: SourceHandler[A]
  let _host: String
  let _port: U16
  let _stream: String

  new val create(
    handler: SourceHandler[A],
    host: String,
    port: U16,
    stream_id: String)
  =>
    """
    Decode each replay record body with handler. At launch, Fitzroy validates
    the numeric address and checks that stream_id is nonempty. The stream_id,
    application metadata, and stage descriptions must fit together inside the
    1 MiB checkpoint description limit.
    """
    _handler = handler
    _host = host
    _port = port
    _stream = stream_id

  fun _address(): String => _host
  fun _service(): U16 => _port
  fun _stream_id(): String => _stream
  fun _decode_with(): SourceHandler[A] => _handler
