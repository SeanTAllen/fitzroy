use net = "net"

actor \nodoc\ _ExtraReceiver is _ReceiverOwner
  let _probe: _ExtraOwner
  let _receiver: _Receiver
  let _expected: String
  var _received: USize = 0

  new create(probe: _ExtraOwner, auth: net.TCPListenAuth, expected: String) =>
    _probe = probe
    _expected = expected
    _receiver = _Receiver(this, auth, false)

  be listened(port: U16) => _probe.extra_listened(port)

  be receiver_ready() => _probe.extra_ready()

  be received(bytes: String) =>
    if not _expected.at(bytes, _received.isize()) then
      _probe.failed("wrong second output at " + _received.string())
    end
    _received = _received + bytes.size()

  be receiver_closed() =>
    if _received != _expected.size() then _probe.failed("short second output")
    else _probe.extra_closed()
    end

  be failed(reason: String) => _probe.failed(reason)

  be dispose() => _receiver.shutdown()
