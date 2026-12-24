use net = "net"

primitive _Idle
primitive _Accepted
primitive _Closed

class _Send
  """
  Call offer only when idle() returns true. After the socket accepts a
  payload, wait for the matching send completion.
  """
  var _state: (_Idle | Array[ByteSeq] val | _Accepted | _Closed) = _Idle
  var _armed: Bool = false
  var _id: USize = 0

  fun idle(): Bool => _state is _Idle

  fun refused(): Bool =>
    match _state
    | let pending: Array[ByteSeq] val => true
    else false
    end

  // Replacing a refused heartbeat with credit preserves the write deadline.
  fun ref replace(data: Array[ByteSeq] val) ? =>
    if not refused() then error end
    _state = data

  fun ref offer(data: Array[ByteSeq] val, socket: _Sender): Bool =>
    _state = data
    flush(socket)

  fun ref flush(socket: _Sender): Bool =>
    """
    Retry a refused send on the next writable notification. The original
    deadline covers the entire write, including retries.
    """
    match _state
    | let bytes: Array[ByteSeq] val =>
      match \exhaustive\ socket.send(bytes)
      | net.SendAccepted | net.SendErrorNotWriteable =>
        if idle() or (_state is _Closed) or _armed then return true end
        _armed = socket.arm()
        _armed
      | net.SendErrorNotConnected => false
      end
    else
      true
    end

  fun ref accepted(id: USize) =>
    _id = id
    _state = _Accepted

  fun ref sent(id: USize, socket: _Sender): Bool =>
    if (_state is _Accepted) and (_id == id) then
      if _armed then socket.cancel() end
      _armed = false
      _state = _Idle
      true
    else
      false
    end

  fun ref expired(draining: Bool): (String | None) =>
    if _state is _Closed then return None end
    if (not draining) and (not _armed) then return None end
    _state = _Closed
    if draining then "drain / deadline exceeded"
    else "output / deadline exceeded"
    end

  fun ref close(): Bool =>
    let complete = idle()
    _state = _Closed
    complete

interface _Sender
  fun ref send(data: Array[ByteSeq] val): net.SendResult
  fun ref arm(): Bool
  fun ref cancel()
