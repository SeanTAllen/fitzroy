use net = "net"

class _Deadline
  var _token: (net.TimerToken | None) = None

  fun ref arm(socket: net.TCPConnection): Bool =>
    if _token isnt None then return true end
    match net.MakeTimerDuration(30_000)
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
