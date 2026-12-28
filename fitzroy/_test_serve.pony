use files = "files"
use net = "net"

actor \nodoc\ _TestServe is _ReceiverObserver
  let _env: Env
  let _proof: _TestOutputProof
  let _mode: String
  let _service: _ServeReceiver
  let _holder: (_OccupiedPort | None)

  new create(
    env: Env,
    proof: _TestOutputProof,
    mode: String,
    port: U16 = 0,
    holder: (_OccupiedPort | None) = None)
  =>
    _holder = holder
    _env = env
    _proof = proof
    _mode = mode
    let id =
      if mode == "wrong" then _ReceiverFixture.other()
      else _ReceiverFixture.id()
      end
    let auth = net.TCPListenAuth(env.root)
    let quota: U64 =
      if (mode == "publish") or (mode == "abandon") then 0 else 61 end
    _service = _ServeReceiver(auth, proof.dir, id, port, quota, this)

  be listening(port: U16) =>
    try _proof.locked()?
    else
      _fail("missing lock at readiness")
      _service.dispose()
      return
    end
    if _mode == "cancel" then
      _env.input(_CancelInput(_service, _env.err))
    end
    _env.out.print("listening 127.0.0.1 " + port.string())
    _env.out.flush()
    if _mode == "input" then
      _CancelInput(_service, _env.err) .> read_failed() .> dispose()
    elseif _mode == "stop" then
      _service.dispose()
      _service.dispose()
    end

  be finished(result: _ReceiverResult) =>
    match _holder
    | let listener: _OccupiedPort => listener.dispose()
    end
    if _mode == "cancel" then _env.input.dispose() end
    try _proof.reopened(_mode)?
    else
      _fail("unexpected ledger at completion")
      return
    end
    match \exhaustive\ result
    | _ReceiverConfirmed => _env.out.print("confirmed")
    | let e: _ReceiverFailure => _fail(e.detail)
    | let err: String => _fail(err)
    end

  fun _fail(reason: String) =>
    _env.err.print(reason)
    _env.exitcode(1)

class \nodoc\ iso _CancelInput is InputNotify
  let _service: _ServeReceiver
  let _err: OutStream

  new iso create(service: _ServeReceiver, err: OutStream) =>
    _service = service
    _err = err

  fun ref read_failed() => _err.print("stdin failed")

  fun ref apply(data: Array[U8] iso) => None
  fun ref dispose() => _service.dispose()

primitive \nodoc\ _TestServeHelper
  fun apply(env: Env, dir: files.FilePath, mode: String) ? =>
    (let run, let target) = parse(mode)?
    let proof = _TestOutputProof(dir)?
    match \exhaustive\ target
    | None =>
      if (run == "resolve") or (run == "publish") or (run == "abandon") then
        proof.reopened("vote")?
      else
        if not dir.mkdir() then error end
        _LedgerStorage.init(dir, _ReceiverFixture.gen()) as _Bytes
        if run == "mismatch" then _Live.ready(dir, 2)?.dispose() end
        if run == "stale" then _Live.ready(dir, 3)?.dispose() end
      end
      if run == "bind" then _OccupiedPort(env, proof)
      else _TestServe(env, proof, run)
      end
    | let port: U16 =>
      proof.locked()?
      if _ClientMode(run) then _ClientMode.launch(env, proof, run, port)?
      else
        let script = _TestPeerScript(proof, run)?
        _TestServicePeer(env, port, consume script)
      end
    end

  fun parse(mode: String): (String, (U16 | None)) ? =>
    let parts = mode.split("-")
    let run = parts(1)?
    let server = parts(0)? == "serve"
    match run
    | "reduced" | "quota" => if server then error end
    | "wrong" | "bind" | "stop" | "input" => if not server then error end
    | "early" | "partial" | "stale" | "cancel" | "vote" | "resolve" | "live" =>
      None
    else if not _ClientMode(run) then error end
    end
    if server and (parts.size() == 2) then return (run, None) end
    if (parts(0)? != "peer") or (parts.size() != 3) then error end
    let port = parts(2)?.u16()?
    if (port == 0) or (parts(2)? != port.string()) then error end
    (run, port)

actor \nodoc\ _OccupiedPort is net.TCPListenerActor
  let _env: Env
  let _proof: _TestOutputProof
  var _socket: net.TCPListener = net.TCPListener.none()

  new create(env: Env, proof: _TestOutputProof) =>
    _env = env
    _proof = proof
    _socket =
      net.TCPListener(
        net.TCPListenAuth(env.root), "127.0.0.1", "0", this, net.IP4)

  fun ref _listener(): net.TCPListener => _socket
  fun ref _on_accept(fd: U32): net.TCPConnectionActor ? => error

  fun ref _on_listening() =>
    _TestServe(_env, _proof, "bind", _socket.local_address().port(), this)

  fun ref _on_listen_failure() =>
    _env.err.print("cannot reserve test port")
    _env.exitcode(2)
