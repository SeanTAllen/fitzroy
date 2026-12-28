use net = "net"
use pt = "pony_test"
use time = "time"

class \nodoc\ _TestConnectorHost is
  (_PairConnectorHost & _ReceiverSocket & _InputTarget)
  let h: pt.TestHelper
  var turn: (_InputTurn | None) = None
  var opens: USize = 0
  var completions: USize = 0
  var commits: USize = 0
  var cancelled: USize = 0
  var owner: (_PairConnectorOwner | None) = None
  var task: (_ConnectorTask | None) = None
  var mode: String = "inline"
  var close_now: Bool = true
  var id: USize = 0
  var closes: USize = 0
  var aborts: USize = 0
  embed results: Array[_ReplayResult] = Array[_ReplayResult]
  embed sent: Array[Array[ByteSeq] val] = Array[Array[ByteSeq] val]

  new create(h': pt.TestHelper) =>
    h = h'

  fun ref socket(): _ReceiverSocket => this

  fun ref open(next: _InputTurn): _InputTarget =>
    opens = opens + 1
    h.assert_eq[USize](1, opens)
    turn = next
    this

  fun identity(): Any tag => h

  fun ref completed(next: _InputTurn) =>
    completions = completions + 1
    turn = next

  fun ref committed(next: _InputTurn) =>
    commits = commits + 1
    turn = next

  fun ref cancel() => cancelled = cancelled + 1

  fun current(): _InputTurn ? => turn as _InputTurn

  fun ref schedule(next: _ConnectorTask) =>
    h.assert_true(task is None)
    task = next

  fun ref finished(result: _ReplayResult) =>
    h.assert_eq[USize](0, results.size())
    results.push(result)

  fun ref send(data: (ByteSeq | ByteSeqIter)): net.SendResult =>
    try
      let o = owner as _PairConnectorOwner
      if mode == "refuse" then return net.SendErrorNotWriteable end
      sent.push(data as Array[ByteSeq] val)
      id = id + 1
      o.accepted(id)
      if mode == "inline" then o.sent_id(id) end
      net.SendAccepted
    else
      h.fail("invalid connector send")
      net.SendErrorNotConnected
    end

  fun ref close() =>
    closes = closes + 1
    if close_now then
      try (owner as _PairConnectorOwner).closed()
      else h.fail("missing connector")
      end
    end

  fun ref hard_close() =>
    aborts = aborts + 1
    if mode == "silent-abort" then return end
    try (owner as _PairConnectorOwner).closed()
    else h.fail("missing connector")
    end

  fun ref tick() ? =>
    let o = owner as _PairConnectorOwner
    o.expired(o.turns.link.wait.current as time.Timer tag, true)

  fun ref step() ? =>
    let o = owner as _PairConnectorOwner
    let next = (task = None) as _ConnectorTask
    o.advance(next)
    let after = task
    let previous = turn
    let writes = sent.size()
    o.advance(next)
    h.assert_true(task is after)
    h.assert_true(previous is turn)
    h.assert_eq[USize](writes, sent.size())

  fun ref run() ? =>
    var steps: USize = 0
    while task isnt None do
      step()?
      steps = steps + 1
      if steps > 100 then error end
    end
