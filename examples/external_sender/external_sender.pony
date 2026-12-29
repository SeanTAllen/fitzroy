"""
Query one Fitzroy worker and print its JSON reply.
"""
use json = "json"
use net = "net"

actor Main
  new create(env: Env) =>
    try
      (let port, let id) = _Options(env.args)?
      let timeout = net.MakeConnectionTimeout(5_000) as net.ConnectionTimeout
      _Query(env, port, id, timeout)
    else
      env.err.print(
        "usage: external_sender --json --external 127.0.0.1:PORT --type QUERY")
      env.exitcode(1)
    end

primitive _Options
  fun apply(args: Array[String] val): (String, U8) ? =>
    var port: String = ""
    var id: U8 = 0
    var output = false
    var i: USize = 1
    while i < args.size() do
      let flag = args(i)?
      i = i + 1
      match flag
      | "--json" | "-j" =>
        if output then error end
        output = true
      | "--external" | "-e" =>
        if port != "" then error end
        let address = args(i)?
        i = i + 1
        let prefix = "127.0.0.1:"
        if not address.at(prefix) then error end
        port = address.trim(prefix.size())
        let number = port.u16()?
        if (number == 0) or (number.string() != port) then error end
      | "--type" | "-t" =>
        if id != 0 then error end
        id = _id(args(i)?)?
        i = i + 1
      else error
      end
    end
    if (not output) or (port == "") or (id == 0) then error end
    (port, id)

  fun _id(name: String): U8 ? =>
    match name
    | "partition-query" => 7
    | "cluster-status-query" => 9
    | "partition-count-query" => 12
    | "source-ids-query" => 14
    | "stateless-partition-query" => 19
    | "state-entity-count-query" => 21
    | "stateless-partition-count-query" => 23
    else error
    end

actor _Query is
  (net.TCPConnectionActor & net.ClientLifecycleEventReceiver)
  let _env: Env
  let _id: U8
  var _socket: net.TCPConnection = net.TCPConnection.none()
  var _done: Bool = false
  var _bytes: Array[U8] iso = recover Array[U8] end

  new create(env: Env, port: String, id: U8, timeout: net.ConnectionTimeout) =>
    _env = env
    _id = id
    _socket =
      net.TCPConnection.client(
        net.TCPConnectAuth(env.root), "127.0.0.1", port, "", this, this
        where connection_timeout = timeout)

  fun ref _connection(): net.TCPConnection => _socket

  fun ref _on_connection_failure(reason: net.ConnectionFailureReason) =>
    _fail("connection failed")

  fun ref _on_connected() =>
    try
      let delay = net.MakeTimerDuration(6_000) as net.TimerDuration
      _socket.set_timer(delay) as net.TimerToken
    else
      _fail("timer failed")
      return
    end
    let request: Array[U8] val = [0; 0; 0; 2; 0; _id]
    match _socket.send(request)
    | let _: net.SendError => _fail("send failed")
    end

  fun ref _on_send_failed(token: net.SendToken) => _fail("send failed")
  fun ref _on_timer(token: net.TimerToken) => _fail("reply timed out")
  fun ref _on_timer_failure() => _fail("timer failed")
  fun ref _on_closed() => _fail("incomplete reply")

  fun ref _on_received(data: Array[U8] iso): net.ReadAction =>
    if _done then return net.YieldReading end
    try
      if data.size() > (1_048_580 - _bytes.size()) then error end
      if _bytes.size() == 0 then
        _bytes = consume data
      else
        let bytes: Array[U8] val = consume data
        _bytes.copy_from(bytes, 0, _bytes.size(), bytes.size())
      end
      if _bytes.size() < 4 then return net.KeepReading end
      let size =
        (_bytes(0)?.usize() << 24) or (_bytes(1)?.usize() << 16) or
        (_bytes(2)?.usize() << 8) or _bytes(3)?.usize()
      if (size < 2) or (size > 1_048_576) then error end
      if _bytes.size() < (size + 4) then return net.KeepReading end
      if _bytes.size() != (size + 4) then error end
      let packet: String val =
        String.from_iso_array(_bytes = recover Array[U8] end)
      let result = _Reply(_id, packet)?
      _done = true
      _env.out.print(result)
      _socket.hard_close()
    else
      _fail("invalid reply")
    end
    net.YieldReading

  fun ref _fail(reason: String) =>
    if _done then return end
    _done = true
    _env.err.print("external_sender / " + reason)
    _env.exitcode(1)
    _socket.hard_close()

primitive _Reply
  fun apply(id: U8, packet: String): String ? =>
    if packet(4)? != 0 then error end
    let kind = packet(5)?
    if (id == 9) and (kind == 11) and (packet.size() == 6) then
      return "{\"processing_messages\": false}"
    end
    if kind != (id + 1) then error end
    let body = packet.trim(6)
    var i: USize = 0
    while i < body.size() do
      (let point, let width) = body.utf32(i.isize())?
      // A literal replacement character occupies three bytes.
      if (point == 0xFFFD) and (width == 1) then error end
      i = i + width.usize()
    end
    let root: _OneObject ref = _OneObject
    let parser = json.JSONTokenParser(root)
    parser.feed(body)?
    parser.finish()?
    if parser.incomplete() or (not root.done) then error end
    body

class _OneObject is json.JSONTokenNotify
  var _objects: USize = 0
  var done: Bool = false

  fun ref apply(parser: json.JSONTokenParser, token: json.JSONToken) =>
    if done then
      parser.abort()
    elseif token is json.JSONTokenObjectStart then
      _objects = _objects + 1
    elseif _objects == 0 then
      parser.abort()
    elseif token is json.JSONTokenObjectEnd then
      _objects = _objects - 1
      done = _objects == 0
    end
