use buffered = "buffered"
use collections = "collections"
use crypto = "crypto"
use net = "net"

primitive _Uninitialized

type _StatusPhase is (_Uninitialized | _Running | _Draining | _Finished)

primitive _ClusterQuery
primitive _SourceIdsQuery
primitive _EntityCountQuery
primitive _CountsUnavailable
primitive _AllQuery
primitive _AllCountQuery
primitive _StatelessQuery
primitive _StatelessCountQuery

type _PartitionQuery is
  (_AllQuery | _AllCountQuery | _StatelessQuery | _StatelessCountQuery)

type _WorkerQuery is (_ClusterQuery | _SourceIdsQuery | _EntityCountQuery)
type _Query is (_WorkerQuery | _PartitionQuery)

primitive _StatusWire
  fun _initializer(): String => "initializer"
  fun _worker(): String => "worker1"

  fun request(data: Array[U8] box): (_Query | None) =>
    if data.size() != 6 then return None end
    try
      if (data(0)? != 0) or (data(1)? != 0) or (data(2)? != 0) or
        (data(3)? != 2) or (data(4)? != 0)
      then
        return None
      end
      match data(5)?
      | 7 => _AllQuery
      | 9 => _ClusterQuery
      | 12 => _AllCountQuery
      | 14 => _SourceIdsQuery
      | 19 => _StatelessQuery
      | 21 => _EntityCountQuery
      | 23 => _StatelessCountQuery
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

  fun merged_sources(
    left: String,
    right: String,
    left_bound: Bool,
    right_bound: Bool)
    : Array[ByteSeq] val ?
  =>
    let ids = Array[String]
    if left_bound then ids.push("\"" + source_id(left, false)? + "\"") end
    if right_bound then
      let slot: USize = if left == right then 1 else 0 end
      ids.push("\"" + source_id(right, false, slot)? + "\"")
    end
    _frame(15, "{\"source_ids\":[" + ",".join(ids.values()) + "]}")

  fun source_id(name: String, paired: Bool, slot: USize = 0): String ? =>
    // Wallaroo numbers TCP slots from zero and reads the digest as a
    // little-endian integer. This ID labels a source within one job.
    let worker = if paired then _worker() else _initializer() end
    let key: String val = worker + ":" + name + " source " + slot.string()
    let reader = buffered.Reader
    reader.append(crypto.MD5(key)?)
    reader.u128_le()?.string()

  fun entities(
    positions: Array[USize] val,
    counts: (Array[USize] val | None | _CountsUnavailable))
    : Array[ByteSeq] val ?
  =>
    // A queued query can reach a replay session after it releases the store.
    // None means a plain worker still has no keys.
    let available =
      match \exhaustive\ counts
      | _CountsUnavailable => error
      | let live: Array[USize] val =>
        if live.size() != positions.size() then error end
        live
      | None => None
      end
    let out = recover iso String end
    out.push('{')
    for (i, position) in positions.pairs() do
      if i > 0 then out.push(',') end
      let count: USize =
        match \exhaustive\ available
        | let values: Array[USize] val => values(i)?
        | None => 0
        end
      out
        .> push('"')
        .> append(position.string())
        .> append("\":")
        .> append(count.string())
      if out.size() > (U32.max_value().usize() - 3) then error end
    end
    out.push('}')
    _frame(22, consume out)

  fun partitions(parts: _Partitions, query: _PartitionQuery)
    : Array[ByteSeq] val ?
  =>
    let worker = if parts.connector then _worker() else _initializer() end
    (let reply_id: U16, let counts: Bool, let both: Bool) =
      match \exhaustive\ query
      | _AllQuery => (8, false, true)
      | _AllCountQuery => (13, true, true)
      | _StatelessQuery => (20, false, false)
      | _StatelessCountQuery => (24, true, false)
      end
    let body =
      recover val
        let out = String
        if both then
          out.append("{\"state_partitions\":")
          _group(out, parts.state, worker, counts)?
          out.append(",\"stateless_partitions\":")
        end
        _group(out, parts.stateless, worker, counts)?
        if both then out.push('}') end
        out
      end
    if body.size() > (U32.max_value().usize() - 2) then error end
    _frame(reply_id, body)

  fun _group(
    out: String ref,
    positions: Array[USize] val,
    worker: String,
    counts: Bool)
    ?
  =>
    out.push('{')
    for (i, position) in positions.pairs() do
      if i > 0 then out.push(',') end
      let id = position.string()
      out .> push('"') .> append(id) .> append("\":{\"")
        .> append(worker) .> append("\":")
      if not counts then
        out .> append("[\"") .> append(id) .> append("\"]")
      else
        out.push('1')
      end
      out.push('}')
      if out.size() > U32.max_value().usize() then error end
    end
    out.push('}')

  fun _frame(id: U16, body: String): Array[ByteSeq] val =>
    let w = buffered.Writer
    w .> u32_be(body.size().u32() + 2) .> u16_be(id) .> write(body).done()

primitive _StatusPort
  fun merged(port: U16, left: _Endpoints, right: _Endpoints, peer: U16): Bool =>
    (port != right.port) and available(port, left, peer)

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
  be entity_count_query(client: _StatusClient)
  be failed(reason: String)

actor _StatusListener is net.TCPListenerActor
  let _owner: _StatusOwner
  let _parts: _Partitions
  let _auth: net.TCPServerAuth
  let _clients: collections.SetIs[_StatusClient] =
    collections.SetIs[_StatusClient]
  var _stopping: Bool = false
  var _socket: net.TCPListener = net.TCPListener.none()

  new create(
    root: AmbientAuth,
    owner: _StatusOwner,
    port: U16,
    parts: _Partitions)
  =>
    _parts = parts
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
    let client = _StatusClient(this, _owner, _auth, fd, _parts)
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
  let _parts: _Partitions
  var _socket: net.TCPConnection = net.TCPConnection.none()
  embed _deadline: _Deadline = _Deadline

  new create(
    listener: _StatusListener,
    owner: _StatusOwner,
    auth: net.TCPServerAuth,
    fd: U32,
    parts: _Partitions)
  =>
    _parts = parts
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
    | _EntityCountQuery => _owner.entity_count_query(this)
    | let query: _PartitionQuery =>
      try _send(_StatusWire.partitions(_parts, query)?)
      else _socket.hard_close()
      end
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

  be merged_sources(left: String, right: String, a: Bool, b: Bool) =>
    try _send(_StatusWire.merged_sources(left, right, a, b)?)
    else _socket.hard_close()
    end

  be entities(counts: (Array[USize] val | None | _CountsUnavailable)) =>
    try _send(_StatusWire.entities(_parts.state, counts)?)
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
