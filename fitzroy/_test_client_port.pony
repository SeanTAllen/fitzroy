use net = "net"

class \nodoc\ _TestClientPort is (_OutputPort & _ReceiverSocket)
  let h: _SnapCheck
  var transport: (_OutputTransport | None) = None
  var mode: String = "inline"
  var on_abort: String = "closed"
  var inline_close: Bool = false
  var id: USize = 0
  var closes: USize = 0
  var aborts: USize = 0
  embed attempts: Array[Array[ByteSeq] val] = Array[Array[ByteSeq] val]
  embed sent: Array[Array[ByteSeq] val] = Array[Array[ByteSeq] val]
  embed turns: Array[_OutputTurn] = Array[_OutputTurn]
  embed results: Array[_OutputResult] = Array[_OutputResult]

  new create(h': _SnapCheck) => h = h'

  fun ref socket(): _ReceiverSocket => this

  fun ref send(data: (ByteSeq | ByteSeqIter)): net.SendResult =>
    try
      let t = transport as _OutputTransport
      let chunks = data as Array[ByteSeq] val
      attempts.push(chunks)
      match mode
      | "refuse" => return net.SendErrorNotWriteable
      | "disconnect" => return net.SendErrorNotConnected
      end
      sent.push(chunks)
      id = id + 1
      t.accepted(id)
      match mode
      | "inline" => t.sent_id(id)
      | "delay" => None
      | "lost" => t.closed()
      else error
      end
      net.SendAccepted
    else
      h.fail("unexpected client send")
      net.SendErrorNotConnected
    end

  fun ref close() =>
    closes = closes + 1
    if inline_close then
      match transport
      | let t: _OutputTransport => t.closed()
      end
    end

  fun ref hard_close() =>
    aborts = aborts + 1
    match transport
    | let t: _OutputTransport =>
      match on_abort
      | "closed" => t.closed()
      | "failure" => t.connection_failed(net.ConnectionFailedTCP)
      | "silent" => None
      else h.fail("unknown close mode")
      end
    end

  fun ref progress(turn: _OutputTurn) => turns.push(turn)
  fun ref finished(result: _OutputResult) => results.push(result)
