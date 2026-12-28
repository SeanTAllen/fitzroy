use m = "msgpack"
use net = "net"
use pt = "pony_test"
use time = "time"

class \nodoc\ _TestListenerHost is (_PairListenerHost & _ReceiverSocket)
  let h: pt.TestHelper
  let target: _TestReplayTarget
  var owner: (_PairListenerOwner | None) = None
  var decision: (_WorkerDecision | None) = None
  var task: (_ListenerTask | None) = None
  var mode: String = "inline"
  var close_now: Bool = true
  var id: USize = 0
  var closes: USize = 0
  var aborts: USize = 0
  embed results: Array[_ReplayResult] = Array[_ReplayResult]
  embed sent: Array[Array[ByteSeq] val] = Array[Array[ByteSeq] val]

  new create(h': pt.TestHelper) =>
    h = h'
    target = _TestReplayTarget.keyed(h)

  fun ref socket(): _ReceiverSocket => this

  fun ref open(d: _WorkerDecision): (_OutputTarget | String) =>
    if mode == "open-error" then return "output / invalid session" end
    h.assert_true(decision is None)
    decision = d
    target

  fun ref schedule(next: _ListenerTask) =>
    h.assert_true(task is None)
    task = next

  fun ref finished(result: _ReplayResult) =>
    h.assert_eq[USize](0, results.size())
    results.push(result)

  fun ref send(data: (ByteSeq | ByteSeqIter)): net.SendResult =>
    try
      let o = owner as _PairListenerOwner
      if mode == "refuse" then return net.SendErrorNotWriteable end
      sent.push(data as Array[ByteSeq] val)
      id = id + 1
      o.accepted(id)
      if mode == "inline" then o.sent_id(id) end
      net.SendAccepted
    else
      h.fail("invalid listener send")
      net.SendErrorNotConnected
    end

  fun ref close() =>
    closes = closes + 1
    if close_now then
      try (owner as _PairListenerOwner).closed()
      else h.fail("missing listener")
      end
    end

  fun ref hard_close() =>
    aborts = aborts + 1
    if mode == "silent-abort" then return end
    try (owner as _PairListenerOwner).closed()
    else h.fail("missing listener")
    end

  fun ref reply(): _ToConnector ? =>
    let body = _CutExample.unpack(sent.shift()?)?
    _PairConnectorCodec.decode(body, m.ZeroCopyReader)?

  fun ref tick(epoch: U64, sequence: U64) ? =>
    let o = owner as _PairListenerOwner
    let token = task
    o.expired(o.turns.link.wait.current as time.Timer tag, true)
    let msg = reply()? as _CoordBusy
    h.assert_eq[U64](epoch, msg.epoch)
    h.assert_eq[U64](sequence, msg.sequence)
    h.assert_true(task is token)

  fun ref step() ? =>
    let o = owner as _PairListenerOwner
    let next = (task = None) as _ListenerTask
    o.advance(next)
    let after = task
    let actions = target.commands.size()
    let writes = sent.size()
    o.advance(next)
    h.assert_true(task is after)
    h.assert_eq[USize](actions, target.commands.size())
    h.assert_eq[USize](writes, sent.size())

  fun ref run() ? =>
    var steps: USize = 0
    while task isnt None do
      step()?
      steps = steps + 1
      if steps > 100 then error end
    end
