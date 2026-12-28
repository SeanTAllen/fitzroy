use net = "net"
use pt = "pony_test"
use time = "time"

type _TestSending is _TestTurnSocket[_ToListener, _ToConnector]
type _TestServing is _TestTurnSocket[_ToConnector, _ListenerMessage]

class \nodoc\ _TestTurnSocket[C: Any val, M: Any val] is
  (_PairTurnPort & _ReceiverSocket)
  let h: pt.TestHelper
  var _turns: (_PairTurns[C, M] | None) = None
  var beat: _CoordBusy
  var mode: String = "inline"
  var immediate: Bool = true
  var id: USize = 0
  var closes: USize = 0
  var aborts: USize = 0
  embed attempts: Array[Array[ByteSeq] val] = Array[Array[ByteSeq] val]

  new create(h': pt.TestHelper, codec: _LinkCodec[C, M], beat': _CoordBusy) =>
    h = h'
    beat = beat'
    _turns = _PairTurns[C, M](this, _WatchStub, codec)

  fun ref turns(): _PairTurns[C, M] ? => _turns as _PairTurns[C, M]

  fun ref socket(): _ReceiverSocket => this
  fun heartbeat(): _CoordBusy => beat

  fun valid(busy: _CoordBusy): Bool =>
    (busy.epoch == 7) and (busy.sequence == 3)

  fun ref send(data: (ByteSeq | ByteSeqIter)): net.SendResult =>
    try
      let t = turns()?
      attempts.push(data as Array[ByteSeq] val)
      match mode
      | "refuse" => return net.SendErrorNotWriteable
      | "disconnect" => return net.SendErrorNotConnected
      end
      id = id + 1
      t.accepted(id)
      match mode
      | "inline" => t.sent_id(id)
      | "delay" => None
      | "lost" => t.closed()
      else error
      end
      h.assert_true(t.take() is None)
      net.SendAccepted
    else
      h.fail("unexpected send")
      net.SendErrorNotConnected
    end

  fun ref close() =>
    try
      let t = turns()?
      closes = closes + 1
      if immediate then t.closed() end
      h.assert_true(t.take() is None)
    else h.fail("missing socket owner")
    end

  fun ref hard_close() =>
    try
      let t = turns()?
      aborts = aborts + 1
      t.sent_id(id)
      t.closed()
      h.assert_true(t.take() is None)
    else h.fail("missing socket owner")
    end

  fun ref feed(data: _Bytes) ? =>
    let t = turns()?
    t.receive(recover iso data.clone() end)

  fun ref tick() ? =>
    let t = turns()?
    t.expired(t.link.wait.current as time.Timer tag, true)

  fun ref failure(reason: String) ? =>
    let t = turns()?
    h.assert_eq[String](reason, t.take() as String)
    late()?

  fun ref late() ? =>
    let t = turns()?
    let a = aborts
    let c = closes
    let n = attempts.size()
    h.assert_true(t.link.stopped)
    t.closed()
    t.fail("late failure")
    t.writable()
    t.accepted(id + 1)
    t.sent_id(id + 1)
    feed([0])?
    h.assert_true(t.take() is None)
    h.assert_eq[USize](a, aborts)
    h.assert_eq[USize](c, closes)
    h.assert_eq[USize](n, attempts.size())

primitive \nodoc\ _TestTurns
  fun connector(h: pt.TestHelper): _TestSending =>
    _TestSending(h, _PairConnectorCodec, _CoordBusy(7, 3))

  fun listener(h: pt.TestHelper): _TestServing =>
    _TestServing(h, _PairListenerCodec, _CoordBusy(7, 3))

  fun busy(): _Bytes ? =>
    _Join(_PairConnectorCodec.encode(_CoordBusy(7, 3))?)

  fun credit(): _Bytes ? =>
    _Join(_PairListenerCodec.encode(_CoordCredit(7, 3))?)

  fun chunks(): Array[ByteSeq] val ? =>
    let transfer = _Transfer.for_epoch(7)?
    transfer(["a"; "b"], 4) as Array[ByteSeq] val
