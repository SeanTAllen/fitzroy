use pt = "pony_test"
use time = "time"

class \nodoc\ iso _TestPairTurns is pt.UnitTest
  fun name(): String => "committed/coord/turns/order"

  fun apply(h: pt.TestHelper) ? =>
    let busy = _TestTurns.busy()?
    let credit = _TestTurns.credit()?
    let chunks = _TestTurns.chunks()?
    let data = _Join(chunks)
    let left = _Join([busy; busy; credit])
    let right = _Join([busy; busy; data])
    for mode in ["inline"; "delay"; "early"].values() do
      for i in left.keys() do
        _connector(h, mode, left, i)?
      end
      for i in right.keys() do
        _listener(h, mode, right, i, _CutExample.unpack(chunks)?)?
      end
    end
    let max = String.from_array(_TestWireInput.bytes(_Limits.bytes()))
    let transfer = _Transfer.for_epoch(U64.max_value())?
    let large = transfer([max], U64.max_value(), max) as Array[ByteSeq] val
    let both = _Join([busy; busy; busy; busy; _Join(large)])
    h.assert_true(both.size() > (_Wire.limit_v2() + 4))
    _listener(h, "early", both, 0, _CutExample.unpack(large)?)?
    _partial(h, busy, credit)?
    _repeat(h)?

  fun _connector(h: pt.TestHelper, mode: String, data: _Bytes, i: USize) ? =>
    let s = _TestTurns.connector(h)
    let t = s.turns()?
    try
      s.mode = if mode == "inline" then "inline" else "delay" end
      t.begin_local()
      let chunks = _TestTurns.chunks()?
      t.offer(chunks)
      h.assert_true(s.attempts(0)? is chunks)
      if mode == "delay" then t.sent_id(1) end
      if i > 0 then s.feed(data.trim(0, i))? end
      h.assert_true(t.take() is None)
      s.feed(data.trim(i))?
      h.assert_false(t.readable())
      if mode == "early" then
        t.sent_id(42)
        h.assert_true(t.take() is None)
        h.assert_true(t.link.write_timer.active())
        t.sent_id(1)
      end
      let result = t.take() as _PairIncoming[_ToConnector]
      let credit = result.message as _CoordCredit
      h.assert_eq[U64](3, credit.sequence)
      h.assert_true(t.link.wait.active())
      h.assert_false(t.link.write_timer.active())
      t.sent_id(1)
      h.assert_true(t.take() is None)
    else
      h.fail("connector " + mode + " at " + i.string())
      error
    then
      t.fail("done")
    end

  fun _listener(
    h: pt.TestHelper,
    mode: String,
    data: _Bytes,
    i: USize,
    body: _Bytes)
    ?
  =>
    let s = _TestTurns.listener(h)
    let t = s.turns()?
    try
      s.mode = if mode == "inline" then "inline" else "delay" end
      t.begin_local()
      t.control(_CoordCredit(7, 3))
      if mode == "delay" then t.sent_id(1) end
      if i > 0 then s.feed(data.trim(0, i))? end
      h.assert_true(t.take() is None)
      s.feed(data.trim(i))?
      if mode == "early" then
        h.assert_true(t.take() is None)
        t.sent_id(1)
      end
      let event = t.take() as _PairIncoming[_ListenerMessage]
      h.assert_true(event.message is _CoordData)
      h.assert_array_eq[U8](body, event.body)
      h.assert_true(t.take() is None)
    else
      h.fail("listener " + mode + " at " + i.string())
      error
    then
      t.fail("done")
    end

  fun _partial(h: pt.TestHelper, busy: _Bytes, credit: _Bytes) ? =>
    let s = _TestTurns.connector(h)
    let t = s.turns()?
    try
      s.mode = "delay"
      t.begin_local()
      t.offer(_TestTurns.chunks()?)
      let write = t.link.write_timer.current as time.Timer tag
      s.feed(_Join([busy; credit.trim(0, 3)]))?
      let first = t.link.partial.current as time.Timer tag
      h.assert_true(t.link.write_timer.current is write)
      h.assert_false(t.link.wait.active())
      t.sent_id(1)
      h.assert_true(t.link.partial.current is first)
      h.assert_true(t.link.wait.active())
      h.assert_true(t.take() is None)
      s.feed(credit.trim(3))?
      t.expired(write, true)
      t.expired(first, false)
      h.assert_false(t.link.partial.active())
      (t.take() as _PairIncoming[_ToConnector]).message as _CoordCredit
      h.assert_true(t.take() is None)
    else error
    then t.fail("done")
    end

  fun _repeat(h: pt.TestHelper) ? =>
    let s = _TestTurns.connector(h)
    let t = s.turns()?
    try
      s.mode = "delay"
      t.begin_local()
      let transfer = _Transfer.for_epoch(7)?
      for seq in [as U64: 1; 2].values() do
        t.offer(transfer(["x"], seq) as Array[ByteSeq] val)
        let credit = _CoordCredit(7, seq)
        s.feed(_Join(_PairListenerCodec.encode(credit)?))?
        t.sent_id(seq.usize() - 1)
        h.assert_true(t.take() is None)
        t.sent_id(seq.usize())
        let incoming = t.take() as _PairIncoming[_ToConnector]
        h.assert_eq[U64](seq, (incoming.message as _CoordCredit).sequence)
      end
      h.assert_eq[USize](2, s.attempts.size())
    else error
    then t.fail("done")
    end
