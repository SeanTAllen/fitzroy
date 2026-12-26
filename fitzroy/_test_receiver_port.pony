use files = "files"
use net = "net"

class \nodoc\ _TestReceiverPort is (_ReceiverPort & _ReceiverSocket)
  let h: _SnapCheck
  let dir: files.FilePath
  let io: _ResolutionProbe
  var transport: (_ReceiverTransport | None) = None
  var mode: String = "inline"
  var inline_close: Bool = false
  var notify_abort: Bool = true
  var id: USize = 0
  var closes: USize = 0
  var aborts: USize = 0
  embed attempts: Array[_Bytes] = Array[_Bytes]
  embed replies: Array[_Bytes] = Array[_Bytes]
  embed locked: Array[Bool] = Array[Bool]
  embed events: Array[USize] = Array[USize]
  embed results: Array[_ReceiverResult] = Array[_ReceiverResult]

  new create(h': _SnapCheck, dir': files.FilePath, io': _ResolutionProbe) =>
    h = h'
    dir = dir'
    io = io'

  fun ref socket(): _ReceiverSocket => this

  fun ref send(data: (ByteSeq | ByteSeqIter)): net.SendResult =>
    try
      let t = transport as _ReceiverTransport
      let raw = _Join(data as Array[ByteSeq] val)
      attempts.push(raw)
      locked.push(_WriterFixture.held(dir))
      events.push(io.done.size())
      match mode
      | "refuse" => return net.SendErrorNotWriteable
      | "disconnect" => return net.SendErrorNotConnected
      end
      replies.push(raw)
      id = id + 1
      t.accepted(id)
      match mode
      | "inline" => t.sent_id(id)
      | "lost" => t.closed()
      | "delay" => None
      else error
      end
      net.SendAccepted
    else
      h.fail("unexpected send")
      net.SendErrorNotConnected
    end

  fun ref close() =>
    closes = closes + 1
    h.assert_false(_WriterFixture.held(dir))
    if inline_close then
      match transport
      | let t: _ReceiverTransport => t.closed()
      end
    end

  fun ref hard_close() =>
    aborts = aborts + 1
    if not notify_abort then return end
    match transport
    | let t: _ReceiverTransport => t.closed()
    end

  fun ref finished(result: _ReceiverResult) =>
    h.assert_false(_WriterFixture.held(dir))
    results.push(result)
