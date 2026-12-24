actor \nodoc\ _ListenerCapture is _Observer
  let _probe: _Probe

  new create(probe: _Probe) => _probe = probe

  be output(prefix: String) => _probe.peer_address(prefix)

  be finished(status: _Status, out: String, err: String, overflow: Bool) =>
    _probe.listener_finished(status, out, err, overflow)
