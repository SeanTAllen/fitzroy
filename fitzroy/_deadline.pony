use net = "net"

primitive _SocketTimeout
  fun millis(): U64 => 30_000

class _Deadline
  var _token: (net.TimerToken | None) = None

  fun active(): Bool => _token isnt None

  fun ref arm(
    socket: net.TCPConnection,
    millis: U64 = _SocketTimeout.millis())
    : Bool
  =>
    if _token isnt None then return true end
    match net.MakeTimerDuration(millis)
    | let delay: net.TimerDuration =>
      match socket.set_timer(delay)
      | let token: net.TimerToken =>
        _token = token
        return true
      end
    else
      _Unreachable()
    end
    false

  fun ref cancel(socket: net.TCPConnection) =>
    match _token = None
    | let token: net.TimerToken => socket.cancel_timer(token)
    end

  fun ref fired(token: net.TimerToken): Bool =>
    fired_id(token.id)

  fun ref fired_id(id: USize): Bool =>
    match _token
    | let current: net.TimerToken if id == current.id =>
      _token = None
      true
    else
      false
    end
