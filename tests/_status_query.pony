use net = "net"
use proc = "process"

primitive \nodoc\ _StatusConflict
  // Another process can take the port between release and child startup.
  fun retry(
    status: _Status,
    out: String,
    err: String,
    retries: USize,
    label: String = "Word Count / Input")
    : Bool
  =>
    match status
    | let exit: proc.Exited =>
      (retries < 2) and (exit.exit_code() == 1) and (out == "") and
        (err == (label + " / status / listen failed\n"))
    else false
    end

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
  let _probe: _StatusProbe
  let _expected: String
  let _root: AmbientAuth
  let _port: String
  let _retries: USize
  let _request: String
  var _socket: net.TCPConnection = net.TCPConnection.none()
  embed _response: _Transcript = _Transcript(256)

  new create(
    probe: _StatusProbe,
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
      let id = try _request(5)?.string() else "?" end
      _probe.failed("query " + id + " on " + _port + " / " + _difference(bytes))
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

class \nodoc\ _StatusChecks
  embed _cases: Array[(String, U8, String, USize)] =
    Array[(String, U8, String, USize)]
  var _index: USize = 0

  new create(source: String, listener: String, paired: Bool, words: Bool) =>
    _worker(source, paired, false, words)
    if paired then _worker(listener, true, true, words) end

  new waiting(port: String, words: Bool) =>
    _cases.push((port, 9, "\x00\x00\x00\x02\x00\x0b", 0))
    _partitions(port, true, words)

  new before_input(port: String, paired: Bool, words: Bool) =>
    _cases.push((port, 14, _StatusExpected.sources(paired, false), 0))
    _entities(port, words and (not paired), 0)

  new replay(port: String, count: USize) =>
    _cases.push((port, 9, "\x00\x00\x00\x02\x00\x0b", 0))
    _cases.push((port, 14, _StatusExpected.sources(false, false), 0))
    _partitions(port, true, true, count)

  new connector_waiting(port: String) =>
    _cases.push((port, 9, "\x00\x00\x00\x02\x00\x0b", 0))
    _cases.push((port, 14, _StatusExpected.sources(true, true), 0))
    _partitions(port, false, true, None)

  new peer_waiting(port: String, split: Bool) =>
    _cases.push((port, 9, "\x00\x00\x00\x02\x00\x0b", 0))
    _cases.push((port, 14, _StatusExpected.sources(true, true), 0))
    if split then _split(port, true, None)
    else _partitions(port, true, true, None)
    end

  new committed_pair(source: String, listener: String, count: USize) =>
    if source != "" then
      _cases.push((source, 9, "\x00\x00\x00\x02\x00\x0b", 0))
      _cases.push((source, 14, _StatusExpected.sources(true, false), 0))
      _partitions(source, false, true)
    end
    _cases.push((listener, 9, _StatusExpected.running(true), 0))
    _cases.push((listener, 14, _StatusExpected.sources(true, true), 0))
    _partitions(listener, true, true, count)

  new coordinated(
    source: String,
    listener: String,
    split: Bool,
    live': Bool,
    counts: (USize, USize))
  =>
    let cluster =
      if live' then _StatusExpected.running(true)
      else "\x00\x00\x00\x02\x00\x0b"
      end
    if source != "" then
      _cases.push((source, 9, cluster, 0))
      _cases.push((source, 14, _StatusExpected.sources(true, false), 0))
      if split then _split(source, false, counts._1)
      else _partitions(source, false, true)
      end
    end
    _cases.push((listener, 9, cluster, 0))
    _cases.push((listener, 14, _StatusExpected.sources(true, true), 0))
    if split then _split(listener, true, counts._2)
    else _partitions(listener, true, true, counts._2)
    end

  fun ref _split(port: String, listener: Bool, count: (USize | None)) =>
    let ids = if listener then "{\"2\":{\"initializer\":[\"2\"]}}" else "{}" end
    let counts = if listener then "{\"2\":{\"initializer\":1}}" else "{}" end
    let keyed_ids =
      if listener then "{\"3\":{\"initializer\":[\"3\"]}}"
      else "{\"1\":{\"worker1\":[\"1\"]}}"
      end
    let keyed_counts =
      if listener then "{\"3\":{\"initializer\":1}}"
      else "{\"1\":{\"worker1\":1}}"
      end
    let start = if listener then "{\"3\":" else "{\"1\":" end
    _stages(port, ids, counts, keyed_ids, keyed_counts)
    match \exhaustive\ count
    | let n: USize =>
      _cases.push((port, 21, _frame(22, start + n.string() + "}"), 0))
    | None => _cases.push((port, 21, "", 0))
    end

  new window(port: String, count: USize, running: Bool = false) =>
    _cluster(port, false, running)
    _stages(
      port,
      "{}",
      "{}",
      "{\"1\":{\"initializer\":[\"1\"]}}",
      "{\"1\":{\"initializer\":1}}")
    _cases.push((port, 21, _frame(22, "{\"1\":" + count.string() + "}"), 0))

  new local_merge(port: String, running: Bool) =>
    _cluster(port, false, running)
    _sources(
      port,
      "\"94177952253115329952447032500138200010\"," +
      "\"334976978643887780055657067696908131615\"")
    _stages(
      port,
      "{}",
      "{}",
      "{\"1\":{\"initializer\":[\"1\"]}}",
      "{\"1\":{\"initializer\":1}}")
    let counts = if running then "{\"1\":2}" else "{\"1\":0}" end
    _cases.push((port, 21, _frame(22, counts), 0))

  new drained_totals(port: String) =>
    let cluster: String val =
      "{\"processing_messages\":false,\"worker_names\":[\"initializer\"," +
      "\"worker1\"],\"worker_count\":2}"
    _cases.push((port, 9, _frame(10, cluster), 0))
    _sources(port, "\"211297166379139416472310013736622759845\"")
    _cases.push((port, 21, _frame(22, "{\"4\":2,\"5\":1}"), 0))

  new totals(left: String, right: String, rows: USize) =>
    if left != "" then
      _cluster(left, true, rows > 0)
      _sources(left, "\"105845637691324196433877651000048686989\"")
      _stages(
        left,
        "{\"1\":{\"worker1\":[\"1\"]}}",
        "{\"1\":{\"worker1\":1}}",
        "{\"2\":{\"worker1\":[\"2\"]}}",
        "{\"2\":{\"worker1\":1}}")
      _entities(left, true, if rows > 0 then 1 else 0 end)
    end
    _cluster(right, true, left != "", 32)
    let ids =
      if left == "" then ""
      else "\"211297166379139416472310013736622759845\""
      end
    _sources(right, ids)
    _stages(
      right,
      "{\"3\":{\"initializer\":[\"3\"]}}",
      "{\"3\":{\"initializer\":1}}",
      "{\"4\":{\"initializer\":[\"4\"]},\"5\":{\"initializer\":[\"5\"]}}",
      "{\"4\":{\"initializer\":1},\"5\":{\"initializer\":1}}")
    let counts =
      match rows
      | 0 => "{\"4\":0,\"5\":0}"
      | 2 => "{\"4\":0,\"5\":1}"
      else "{\"4\":2,\"5\":1}"
      end
    _cases.push((right, 21, _frame(22, counts), 0))

  fun ref _cluster(
    port: String,
    paired: Bool,
    running: Bool,
    retries: USize = 0)
  =>
    if running then
      _cases.push((port, 9, _StatusExpected.running(paired), retries))
    else
      _cases.push((port, 9, "\x00\x00\x00\x02\x00\x0b", 0))
    end

  fun ref _sources(port: String, ids: String) =>
    _cases.push((port, 14, _frame(15, "{\"source_ids\":[" + ids + "]}"), 0))

  fun ref _stages(
    port: String,
    ids: String,
    counts: String,
    keyed_ids: String,
    keyed_counts: String)
  =>
    _cases.push((port, 19, _frame(20, ids), 0))
    _cases.push((port, 23, _frame(24, counts), 0))
    _cases.push((port, 7, _frame(8, _both(keyed_ids, ids)), 0))
    _cases.push((port, 12, _frame(13, _both(keyed_counts, counts)), 0))

  new live(port: String, count: USize) =>
    _cases.push((port, 9, _StatusExpected.running(false), 0))
    _entities(port, true, count)

  new updated(source: String, listener: String, paired: Bool) =>
    _entities(source, not paired, 2)
    if paired then _entities(listener, true, 2) end

  fun ref _worker(port: String, paired: Bool, listener: Bool, words: Bool) =>
    let retries: USize = if listener then 32 else 0 end
    _cases.push((port, 9, _StatusExpected.running(paired), retries))
    _cases.push((port, 14, _StatusExpected.sources(paired, listener), 0))
    _partitions(port, listener or (not paired), words)

  fun ref _partitions(
    port: String,
    owns_stage: Bool,
    words: Bool,
    count: (USize | None) = 0)
  =>
    let ids =
      if owns_stage then "{\"1\":{\"initializer\":[\"1\"]}}" else "{}" end
    let counts = if owns_stage then "{\"1\":{\"initializer\":1}}" else "{}" end
    let owns_state = words and owns_stage
    let keyed_ids =
      if owns_state then "{\"2\":{\"initializer\":[\"2\"]}}" else "{}" end
    let keyed_counts =
      if owns_state then "{\"2\":{\"initializer\":1}}" else "{}" end
    _stages(port, ids, counts, keyed_ids, keyed_counts)
    match \exhaustive\ count
    | let n: USize => _entities(port, owns_state, n)
    | None => _cases.push((port, 21, "", 0))
    end

  fun _both(keyed: String, plain: String): String =>
    "{\"state_partitions\":" + keyed + ",\"stateless_partitions\":" +
      plain + "}"

  fun ref _entities(port: String, owns_state: Bool, count: USize) =>
    let body: String val =
      if owns_state then "{\"2\":" + count.string() + "}" else "{}" end
    _cases.push((port, 21, _frame(22, body), 0))

  fun _frame(id: U8, body: String): String =>
    String.from_array([0; 0; 0; body.size().u8() + 2; 0; id]) + body

  fun ref start_next(probe: _StatusProbe, root: AmbientAuth): Bool =>
    if _index >= _cases.size() then return false end
    try
      (let port, let id, let expected, let retries) = _cases(_index)?
      _index = _index + 1
      _StatusQuery(
        probe,
        root,
        port,
        expected,
        retries,
        String.from_array([0; 0; 0; 2; 0; id]))
    else
      probe.failed("missing status query")
    end
    true
