use net = "net"

primitive _Idle
primitive _Accepted
primitive _Closed

class _Send
  """
  Call offer only when idle() returns true. After the socket accepts a
  payload, wait for the matching send completion.
  """
  var _state: (_Idle | Array[U8] val | _Accepted | _Closed) = _Idle
  var _id: USize = 0

  fun idle(): Bool => _state is _Idle

  fun ref offer(data: Array[U8] val, socket: _Sender): Bool =>
    _state = data
    flush(socket)

  fun ref flush(socket: _Sender): Bool =>
    """
    Return false only when send reports SendErrorNotConnected. If the socket
    is temporarily unwritable, call flush when it becomes writable.
    """
    match _state
    | let bytes: Array[U8] val =>
      match \exhaustive\ socket.send(bytes)
      | net.SendAccepted | net.SendErrorNotWriteable => true
      | net.SendErrorNotConnected => false
      end
    else
      true
    end

  fun ref accepted(id: USize) =>
    _id = id
    _state = _Accepted

  fun ref sent(id: USize): Bool =>
    if (_state is _Accepted) and (_id == id) then
      _state = _Idle
      true
    else
      false
    end

  fun ref close(): Bool =>
    let complete = idle()
    _state = _Closed
    complete

interface _Sender
  fun ref send(data: (ByteSeq | ByteSeqIter)): net.SendResult
