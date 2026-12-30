actor \nodoc\ _UnusedProbe is (_StatusProbe & _ReceiverOwner)
  """
  A worker can exit with a connection still in the listener's accept queue.
  After exit, the first connection must carry our marker and nothing else.
  """
  let _ok: {()} val
  let _fail: {(String)} val
  var _seen: Bool = false
  var _closed: Bool = false
  var _sent: Bool = false
  var _done: Bool = false

  new create(
    root: AmbientAuth,
    port: U16,
    ok: {()} val,
    fail: {(String)} val)
  =>
    _ok = ok
    _fail = fail
    _StatusQuery(this, root, port.string(), "" where request = "\x00")

  be listened(port: U16) => None
  be receiver_ready() => None

  be received(bytes: String) =>
    if _seen or (bytes != "\x00") then _reject() end
    _seen = true

  be receiver_closed() =>
    if not _seen then _reject() end
    _closed = true
    _check()

  be status_received() =>
    _sent = true
    _check()

  be failed(reason: String) => _reject("sink probe: " + reason)

  fun ref _reject(reason: String = "unexpected sink connection") =>
    if not _done then
      _done = true
      _fail(reason)
    end

  fun ref _check() =>
    if _closed and _sent and (not _done) then
      _done = true
      _ok()
    end
