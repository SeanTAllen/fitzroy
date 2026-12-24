"""
Read length-prefixed records from one loopback client and return their
payloads on the same connection.
"""
use net = "net"
use pt = "pony_test"
use time = "time"

actor \nodoc\ Main is (net.TCPListenerActor & pt.TestList)
  var _socket: net.TCPListener = net.TCPListener.none()
  let _timers: time.Timers = time.Timers
  var _env: (Env | None) = None
  var _session: (_Session | None) = None

  new create(env: Env) =>
    _env = env
    match net.MakeMaxSpawn(1)
    | let limit: net.MaxSpawn =>
      _socket =
        net.TCPListener(
          net.TCPListenAuth(env.root),
          "127.0.0.1",
          "0",
          this where limit = limit)
      _timers(time.Timer(_Deadline(this), time.Nanos.from_seconds(30)))
    else
      _Unreachable()
    end

  new make() => None

  fun tag tests(test: pt.PonyTest) =>
    test(_TestFrames)
    test(_TestSend)

  fun ref _listener(): net.TCPListener => _socket

  fun ref _on_listening() =>
    match _env
    | let env: Env =>
      let port = _socket.local_address().port()
      env.out.print("listening 127.0.0.1 " + port.string())
      env.out.flush()
    end

  fun ref _on_listen_failure() => finished("listen failed", 0)

  fun ref _on_closed() =>
    if _session is None then _finish("listener closed", 0) end

  fun ref _on_accept(fd: U32): _Session ? =>
    if _session isnt None then error end
    let env = _env as Env
    let auth = net.TCPServerAuth(net.TCPListenAuth(env.root))
    let session = _Session(this, auth, fd)
    _session = session
    dispose()
    session

  be ready() =>
    match _env
    | let env: Env =>
      env.out.print("ready")
      env.out.flush()
    end

  be finished(failure: (String | None), records: USize) =>
    _finish(failure, records)

  fun ref _finish(failure: (String | None), records: USize) =>
    match _env
    | let env: Env =>
      _env = None
      _timers.dispose()
      match \exhaustive\ failure
      | let reason: String =>
        env.err.print(reason)
        env.exitcode(1)
      | None => env.out.print("records " + records.string())
      end
    end

  be abort(reason: String) =>
    if _env is None then return end
    _finish(reason, 0)
    _socket.close()
    match _session
    | let session: _Session => session.dispose()
    end

class iso _Deadline is time.TimerNotify
  let _owner: Main

  new iso create(owner: Main) => _owner = owner

  fun ref apply(timer: time.Timer, count: U64): Bool =>
    _owner.abort("worker deadline exceeded")
    false

  fun ref cancel(timer: time.Timer) =>
    // A timer setup failure cancels the timer without calling apply.
    // Main ignores cancellation once it has finished.
    _owner.abort("worker timer failed")
