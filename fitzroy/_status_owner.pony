use buffered = "buffered"
use collections = "collections"
use crypto = "crypto"
use net = "net"

primitive _Uninitialized

type _StatusPhase is (_Uninitialized | _Running | _Draining | _Finished)

primitive _ClusterQuery
primitive _SourceIdsQuery

primitive _StatusWire
  fun _initializer(): String => "initializer"
  fun _worker(): String => "worker1"

  fun request(data: Array[U8] box): (_ClusterQuery | _SourceIdsQuery | None) =>
    if data.size() != 6 then return None end
    try
      if (data(0)? != 0) or (data(1)? != 0) or (data(2)? != 0) or
        (data(3)? != 2) or (data(4)? != 0)
      then
        return None
      end
      match data(5)?
      | 9 => _ClusterQuery
      | 14 => _SourceIdsQuery
      end
    else
      _Unreachable()
      None
    end

  fun reply(phase: (_Uninitialized | _Running | _Draining), pair: Bool)
    : Array[ByteSeq] val
  =>
    if phase is _Uninitialized then return _frame(11, "") end
    let names: Array[String] val =
      if pair then [_initializer(); _worker()] else [_initializer()] end
    let body: String val =
      "{\"processing_messages\":" + (phase is _Running).string() +
      ",\"worker_names\":[\"" + "\",\"".join(names.values()) +
      "\"],\"worker_count\":" + names.size().string() + "}"
    _frame(10, body)

  fun sources(slot: ((String, Bool) | None)): Array[ByteSeq] val ? =>
    let ids: String val =
      match slot
      | (let name: String, let paired: Bool) =>
        "\"" + source_id(name, paired)? + "\""
      else ""
      end
    _frame(15, "{\"source_ids\":[" + ids + "]}")

  fun source_id(name: String, paired: Bool): String ? =>
    // Wallaroo numbers TCP slots from zero and reads the digest as a
    // little-endian integer. This ID labels a source within one job.
    let worker = if paired then _worker() else _initializer() end
    let key: String val = worker + ":" + name + " source 0"
    let reader = buffered.Reader
    reader.append(crypto.MD5(key)?)
    reader.u128_le()?.string()

  fun _frame(id: U16, body: String): Array[ByteSeq] val =>
    let w = buffered.Writer
    w .> u32_be(body.size().u32() + 2) .> u16_be(id) .> write(body).done()

primitive _StatusPort
  fun available(port: U16, endpoints: _Endpoints, peer: U16): Bool =>
    if (port == 0) or (port == peer) or (port == endpoints.port) or
      (port == endpoints.service)
    then
      return false
    end
    for (_, extra) in endpoints.extra.values() do
      if port == extra then return false end
    end
    true

interface tag _StatusOwner
  be status_lost()
  be status_bound(port: U16)
  be status_query(client: _StatusClient)
  be source_ids_query(client: _StatusClient)
  be failed(reason: String)

actor _StatusListener is net.TCPListenerActor
  let _owner: _StatusOwner
  let _auth: net.TCPServerAuth
  let _clients: collections.SetIs[_StatusClient] =
    collections.SetIs[_StatusClient]
  var _stopping: Bool = false
  var _socket: net.TCPListener = net.TCPListener.none()

  new create(root: AmbientAuth, owner: _StatusOwner, port: U16) =>
    _owner = owner
    let auth = net.TCPListenAuth(root)
    _auth = net.TCPServerAuth(auth)
    match net.MakeMaxSpawn(8)
    | let limit: net.MaxSpawn =>
      _socket =
        net.TCPListener(
          auth, "127.0.0.1", port.string(), this where limit = limit)
    else _Unreachable()
    end

  fun ref _listener(): net.TCPListener => _socket

  fun ref _on_listening() =>
    try
      (_, let port) = _socket.local_address().name()?
      _owner.status_bound(port.u16()?)
    else
      _owner.failed("status / cannot read listener address")
    end

  fun ref _on_listen_failure() => _owner.failed("status / listen failed")

  fun ref _on_accept(fd: U32): _StatusClient =>
    let client = _StatusClient(this, _owner, _auth, fd)
    _clients.set(client)
    client

  be closed(client: _StatusClient) => _clients.unset(client)

  fun ref _on_closed() =>
    if not _stopping then _owner.status_lost() end

  be stop() =>
    _stopping = true
    _socket.close()
    for client in _clients.values() do client.dispose() end
    _clients.clear()

actor _StatusClient is
  (net.TCPConnectionActor & net.ServerLifecycleEventReceiver)
  let _listener: _StatusListener
  let _owner: _StatusOwner
  var _socket: net.TCPConnection = net.TCPConnection.none()
  embed _deadline: _Deadline = _Deadline

  new create(
    listener: _StatusListener,
    owner: _StatusOwner,
    auth: net.TCPServerAuth,
    fd: U32)
  =>
    _listener = listener
    _owner = owner
    _socket = net.TCPConnection.server(auth, fd, this, this)

  fun ref _connection(): net.TCPConnection => _socket

  fun ref _on_started() =>
    match net.MakeBufferSize(6)
    | let size: net.BufferSize =>
      if (_socket.buffer_until(size) is net.BufferUntilSet) and
        _deadline.arm(_socket, 5_000)
      then
        return
      end
    end
    _socket.hard_close()

  fun ref _on_received(data: Array[U8] iso): net.ReadAction =>
    // A client can close its write side before the owner replies.
    _socket.mute()
    match \exhaustive\ _StatusWire.request(consume data)
    | _ClusterQuery => _owner.status_query(this)
    | _SourceIdsQuery => _owner.source_ids_query(this)
    | None => _socket.hard_close()
    end
    net.YieldReading

  be reply(phase: _StatusPhase, pair: Bool) =>
    match \exhaustive\ phase
    | _Finished => _socket.hard_close()
    | let live: (_Uninitialized | _Running | _Draining) =>
      _send(_StatusWire.reply(live, pair))
    end

  be sources(slot: ((String, Bool) | None)) =>
    try _send(_StatusWire.sources(slot)?)
    else _socket.hard_close()
    end

  fun ref _send(frame: Array[ByteSeq] val) =>
    match _socket.send(frame)
    | let _: net.SendError => _socket.hard_close()
    end

  fun ref _on_sent(token: net.SendToken) => _socket.hard_close()
  fun ref _on_send_failed(token: net.SendToken) => _socket.hard_close()

  fun ref _on_start_failure(reason: net.StartFailureReason) =>
    _listener.closed(this)

  fun ref _on_closed() => _listener.closed(this)

  fun ref _on_timer(token: net.TimerToken) =>
    if _deadline.fired(token) then _socket.hard_close() end

  fun ref _on_timer_failure() => _socket.hard_close()
