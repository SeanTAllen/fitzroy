use files = "files"
use net = "net"
use pt = "pony_test"
use proc = "process"
use time = "time"

primitive \nodoc\ _ExternalTests
  fun apply(test: pt.PonyTest) =>
    let usage =
      "usage: external_sender --json --external 127.0.0.1:PORT --type QUERY\n"
    let address = "127.0.0.1:1"
    let query = "cluster-status-query"
    let bad: Array[(String, Array[String] val)] val =
      [ ("missing", ["-e"; address; "-t"; query])
        ("repeat", ["-e"; address; "-j"; "--json"; "-t"; query])
        ("no-address", ["-j"; "-t"; query])
        ("no-query", ["-j"; "-e"; address])
        ("address-value", ["-j"; "-t"; query; "-e"])
        ("query-value", ["-j"; "-e"; address; "-t"])
        ("two-addresses",
          ["-j"; "-t"; query; "-e"; address; "--external"; address])
        ("two-queries",
          ["-j"; "-e"; address; "--type"; query; "-t"; query])
        ("unknown", ["-j"; "-e"; address; "-t"; "unknown"])
        ("flag", ["-j"; "-e"; address; "-t"; query; "-x"])
        ("host", ["-j"; "-e"; "localhost:1"; "-t"; query])
        ("zero", ["-j"; "-e"; "127.0.0.1:0"; "-t"; query])
        ("port", ["-j"; "-e"; "127.0.0.1:65536"; "-t"; query])
        ("decimal", ["-j"; "-e"; "127.0.0.1:01"; "-t"; query]) ]
    for (label, args) in bad.values() do
      test(_TestStartup.with_args("external_sender", label, args, usage))
    end

    let queries: Array[(String, U8, U8)] val =
      [ ("partition-query", 7, 8)
        (query, 9, 10)
        ("partition-count-query", 12, 13)
        ("source-ids-query", 14, 15)
        ("stateless-partition-query", 19, 20)
        ("state-entity-count-query", 21, 22)
        ("stateless-partition-count-query", 23, 24) ]
    let body = "{\"1\":{\"worker\":[\"a\",\"\\u0031\",\"\uFFFD\"]}}"
    for (name', request, reply) in queries.values() do
      test(_TestExternal(name', name', request, _packet(reply, body), body))
    end
    test(
      _TestExternal(
        "waiting", query, 9, _packet(11, ""), "{\"processing_messages\": false}"
        where short = true))
    let malformed: String = "{\"a\":\"" + String.from_array([0xff]) + "\"}"
    let fill = String.from_array(recover val Array[U8].init('x', 1_048_566) end)
    let large: String val = "{\"x\":\"" + fill + "\"}"
    let maximum: String val = "\x00\x10\x00\x00\x00\x0a" + large
    test(_TestExternal("maximum", query, 9, maximum, large))
    test(
      _TestExternal(
        "waiting-query",
        "partition-query",
        7,
        _packet(11, ""),
        "",
        "invalid reply"))
    let invalid: Array[(String, String)] val =
      [ ("id", _packet(8, "{}"))
        ("high-id", "\x00\x00\x00\x04\x01\x0a{}")
        ("waiting-body", _packet(11, "{}"))
        ("length", "\x00\x00\x00\x01\x00")
        ("large", "\x00\x10\x00\x01")
        ("array", _packet(10, "[]"))
        ("empty", _packet(10, ""))
        ("incomplete", _packet(10, "{\"a\":"))
        ("partial-token", _packet(10, "{} t"))
        ("multiple", _packet(10, "{}{}"))
        ("utf8", _packet(10, malformed)) ]
    for (label, packet) in invalid.values() do
      test(_TestExternal(label, query, 9, packet, "", "invalid reply"))
    end
    test(
      _TestExternal(
        "truncated",
        query,
        9,
        "\x00\x00\x00\x04\x00\x0a{",
        "",
        "incomplete reply"))
    test(_TestExternal("silent", query, 9, "", "", "reply timed out"))

  fun _packet(id: U8, body: String): String =>
    String.from_array([0; 0; 0; body.size().u8() + 2; 0; id]) + body

class \nodoc\ iso _TestExternal is pt.UnitTest
  let _case: String
  let _query: String
  let _request: U8
  let _reply: String
  let _body: String
  let _failure: String
  let _short: Bool

  new iso create(
    case_name: String,
    query: String,
    request: U8,
    reply: String,
    body: String,
    failure: String = "",
    short: Bool = false)
  =>
    _case = case_name
    _query = query
    _request = request
    _reply = reply
    _body = body
    _failure = failure
    _short = short

  fun name(): String => "integration/external/" + _case

  fun apply(h: pt.TestHelper) ? =>
    let bin = files.Path.dir(h.env.args(0)?)
    let path =
      files.FilePath(
        files.FileAuth(h.env.root), files.Path.join(bin, "external_sender"))
    let body = _body
    let failure = _failure
    let report: _Report =
      {(result, out, err, status) =>
        h.assert_true(result is _EarlyExit)
        match status
        | let exit: proc.Exited =>
          if failure == "" then
            h.assert_eq[I32](0, exit.exit_code())
            _CheckStream(h, "stdout", body + "\n", out)
            _CheckStream(h, "stderr", "", err)
          else
            h.assert_eq[I32](1, exit.exit_code())
            _CheckStream(h, "stdout", "", out)
            let expected: String val = "external_sender / " + failure + "\n"
            _CheckStream(h, "stderr", expected, err)
          end
        else h.fail(status.string())
        end
        h.complete(true)
      }
    h.long_test(time.Nanos.from_seconds(15))
    h.dispose_when_done(
      _ExternalServer(h, path, _query, _request, _reply, _short, report))

actor \nodoc\ _ExternalServer is net.TCPListenerActor
  let _h: pt.TestHelper
  let _path: files.FilePath
  let _query: String
  let _request: U8
  let _reply: String
  let _short: Bool
  let _report: _Report
  var _socket: net.TCPListener = net.TCPListener.none()

  new create(
    h: pt.TestHelper,
    path: files.FilePath,
    query: String,
    request: U8,
    reply: String,
    short: Bool,
    report: _Report)
  =>
    _h = h
    _path = path
    _query = query
    _request = request
    _reply = reply
    _short = short
    _report = report
    let auth = net.TCPListenAuth(h.env.root)
    _socket = net.TCPListener(auth, "127.0.0.1", "0", this)

  fun ref _listener(): net.TCPListener => _socket

  fun ref _on_listen_failure() => _h.complete(false)

  fun ref _on_listening() =>
    let address: String val =
      "127.0.0.1:" + _socket.local_address().port().string()
    let args: Array[String] val =
      if _short then ["-t"; _query; "-e"; address; "-j"]
      else ["--json"; "--external"; address; "--type"; _query]
      end
    let delay = time.Nanos.from_seconds(12)
    _h.dispose_when_done(
      _Worker(
        _h.env, _path, args, delay, delay, _report
        where stdout_limit = _reply.size().max(4096)))

  fun ref _on_accept(fd: U32): _ExternalPeer =>
    let peer = _ExternalPeer(_h, fd, _request, _reply)
    _h.dispose_when_done(peer)
    dispose()
    peer

actor \nodoc\ _ExternalPeer is
  (net.TCPConnectionActor & net.ServerLifecycleEventReceiver)
  let _h: pt.TestHelper
  let _request: U8
  let _reply: String
  var _socket: net.TCPConnection = net.TCPConnection.none()

  new create(h: pt.TestHelper, fd: U32, request: U8, reply: String) =>
    _h = h
    _request = request
    _reply = reply
    let auth = net.TCPServerAuth(net.TCPListenAuth(h.env.root))
    _socket = net.TCPConnection.server(auth, fd, this, this)

  fun ref _connection(): net.TCPConnection => _socket

  fun ref _on_start_failure(reason: net.StartFailureReason) =>
    _h.complete(false)

  fun ref _on_started() =>
    match net.MakeBufferSize(6)
    | let size: net.BufferSize =>
      if _socket.buffer_until(size) is net.BufferUntilSet then return end
    end
    _h.complete(false)

  fun ref _on_received(data: Array[U8] iso): net.ReadAction =>
    _h.assert_array_eq[U8]([0; 0; 0; 2; 0; _request], consume data)
    if _reply != "" then
      match _socket.send(_reply)
      | let _: net.SendError => _h.complete(false)
      end
    end
    net.YieldReading

  fun ref _on_sent(token: net.SendToken) => _socket.close()
