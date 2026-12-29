use net = "net"

primitive \nodoc\ _StatusAddress
  fun apply(prefix: String): (String, String) ? =>
    let marker = "status 127.0.0.1 "
    if not prefix.at(marker) then error end
    let endline = prefix.find("\n")?.usize()
    let port = prefix.trim(marker.size(), endline)
    if (port.u16()? == 0) or (port.u16()?.string() != port) then error end
    (port, prefix.trim(endline + 1))

actor \nodoc\ _StatusQuery is
  (net.TCPConnectionActor & net.ClientLifecycleEventReceiver)
  let _probe: _Probe
  let _expected: String
  let _root: AmbientAuth
  let _port: String
  let _retries: USize
  let _request: String
  var _socket: net.TCPConnection = net.TCPConnection.none()
  embed _response: _Transcript = _Transcript(256)

  new create(
    probe: _Probe,
    root: AmbientAuth,
    port: String,
    expected: String,
    retries: USize = 0,
    request: String = "\x00\x00\x00\x02\x00\x09")
  =>
    _root = root
    _port = port
    _retries = retries
    _request = request
    _probe = probe
    _expected = expected
    _socket =
      net.TCPConnection.client(
        net.TCPConnectAuth(root), "127.0.0.1", port, "", this, this)

  fun ref _connection(): net.TCPConnection => _socket

  fun ref _on_connection_failure(reason: net.ConnectionFailureReason) =>
    _probe.failed("status connection failed")

  fun ref _on_connected() =>
    match _socket.send(_request)
    | let _: net.SendError =>
      _probe.failed("status request failed")
      _socket.hard_close()
    end

  fun ref _on_sent(token: net.SendToken) => _socket.close()

  fun ref _on_received(data: Array[U8] iso): net.ReadAction =>
    _response.append(consume data)
    net.KeepReading

  fun ref _on_closed() =>
    let bytes = _response.string()
    // The connector can print ready before the listener handles started.
    if (_retries > 0) and (bytes == "\x00\x00\x00\x02\x00\x0b") then
      _StatusQuery(_probe, _root, _port, _expected, _retries - 1, _request)
    elseif _response.overflow() then
      _probe.failed("status reply exceeds 256 bytes")
    elseif bytes != _expected then
      _probe.failed(_difference(bytes))
    else
      _probe.status_received()
    end

  fun _difference(bytes: String): String =>
    var i: USize = 0
    try
      while i < bytes.size().min(_expected.size()) do
        if bytes(i)? != _expected(i)? then
          return "status byte " + i.string() + ": expected " +
            _expected(i)?.string() + ", got " + bytes(i)?.string()
        end
        i = i + 1
      end
    else
      return "cannot compare status bytes"
    end
    "expected " + _expected.size().string() + " status bytes, got " +
      bytes.size().string()

primitive \nodoc\ _StatusExpected
  fun sources(paired: Bool, listener: Bool): String =>
    let body: String val =
      if listener then
        "{\"source_ids\":[]}"
      elseif paired then
        "{\"source_ids\":[\"36495755345162841133819368395580604978\"]}"
      else
        "{\"source_ids\":[\"9810936489719259042164684688442836329\"]}"
      end
    String.from_array([0; 0; 0; body.size().u8() + 2; 0; 15]) + body

  fun running(paired: Bool): String =>
    let body: String val =
      if paired then
        "{\"processing_messages\":true,\"worker_names\":[\"initializer\"," +
          "\"worker1\"],\"worker_count\":2}"
      else
        "{\"processing_messages\":true,\"worker_names\":[\"initializer\"]," +
          "\"worker_count\":1}"
      end
    String.from_array([0; 0; 0; body.size().u8() + 2; 0; 10]) + body
