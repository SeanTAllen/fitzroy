use net = "net"

primitive \nodoc\ _PublicationInput
  fun apply(): Array[String] val => ["a"; "b"; "b a a"; ""; ""; ""; "b a"]

// Each restart must use the same frame numbers and payloads.
actor \nodoc\ _PublicationSender is _RecClientOwner
  let _env: Env
  let _client: _TestReplayClient
  let _input: Array[String] val = _PublicationInput()
  let _trace: String ref = String
  var _resumed: Bool = false
  var _waiting: U64 = 0
  var _failed: Bool = false

  new create(env: Env, port: U16) =>
    _env = env
    _client = _TestReplayClient(this, net.TCPConnectAuth(env.root), port, 0)

  be client_resume(run_id: USize, pos: U64, stream_id: String) =>
    if _failed then return end
    if _resumed or (stream_id != "s1") then
      _fail("unexpected RESUME")
      return
    end
    _resumed = true
    _trace.append("resume " + pos.string() + " " + stream_id + "\n")
    try
      match pos
      | 0 | 2 | 4 => _send(pos + 1, pos + 2)?
      | 7 => _end()
      else error
      end
    else _fail("invalid resume position or input")
    end

  fun ref _send(first: U64, last: U64) ? =>
    var frame = first
    while frame <= last do
      let body = _input((frame - 1).usize())?
      _client.send_msg(_RecMsg.data(frame, body)?)
      _trace.append("submit " + frame.string() + "\n")
      frame = frame + 1
    end
    _waiting = last

  fun ref _end() =>
    _client.send_msg(_RecMsg.finish(7))
    _trace.append("end 7\n")

  be client_checkpointed(run_id: USize, pos: U64) =>
    if _failed then return end
    if (_waiting == 0) or (pos != _waiting) then
      _fail("unexpected ACK " + pos.string())
      return
    end
    _trace.append("ack " + pos.string() + "\n")
    _waiting = 0
    try
      match pos
      | 2 => _send(3, 4)?
      | 6 =>
        _send(7, 7)?
        _end()
      | 7 => None
      else error
      end
    else _fail("unexpected progress")
    end

  be client_closed(run_id: USize) =>
    if not _failed then _env.out.print(_trace.clone() + "closed") end

  be client_failed(run_id: USize, reason: String) => _fail(reason)

  fun ref _fail(reason: String) =>
    if _failed then return end
    _failed = true
    _client.close_client()
    _env.err.print(reason)
    _env.exitcode(1)

actor \nodoc\ _EndSender is _RecClientOwner
  let _env: Env
  let _client: _TestReplayClient
  var _resumed: Bool = false

  new create(env: Env, port: U16) =>
    _env = env
    _client = _TestReplayClient(this, net.TCPConnectAuth(env.root), port, 0)

  be client_resume(run_id: USize, pos: U64, stream_id: String) =>
    if _resumed or (stream_id != "lines") or (pos != 4) then
      _fail("unexpected RESUME")
      return
    end
    _resumed = true
    _client.send_msg(_RecMsg.finish(pos))

  be client_checkpointed(run_id: USize, pos: U64) =>
    _fail("unexpected ACK " + pos.string())

  be client_closed(run_id: USize) =>
    if _resumed then _env.out.print("resume 4 lines\nend 4\nclosed")
    else _fail("closed before RESUME")
    end

  be client_failed(run_id: USize, reason: String) => _fail(reason)

  fun ref _fail(reason: String) =>
    _client.close_client()
    _env.err.print(reason)
    _env.exitcode(1)
