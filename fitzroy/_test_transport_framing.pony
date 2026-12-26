use pt = "pony_test"

class \nodoc\ iso _TestTransportFraming is pt.UnitTest
  fun name(): String => "ledger/transport/framing"

  fun apply(h: pt.TestHelper) ? =>
    _maximum(h)?
    for op in ["empty"; "bad"; "oversized"; "header"; "body"].values() do
      _invalid(h, op)?
    end
    for op in ["hello"; "prepare"; "commit"; "confirm"].values() do
      for n in [as USize: 1; 2; 3; 4; 0].values() do
        _suffix(h, op, n)?
      end
    end
    for commit in [true; false].values() do _resolution(h, commit)? end

  fun _maximum(h: pt.TestHelper) ? =>
    let id = _ReceiverFixture.id()
    let owner = _LedgerFixture.bytes(1, 16)
    let text = _LedgerFixture.bytes(2, _Limits.bytes())
    let hello = _WideRecovery.hello(id, owner, text, text)
    let limit = _ReceiverProtocol.hello()
    h.assert_eq[USize](limit, hello.size())
    let b = _ReceiverWire.open(hello)?.binding
    let s = _History(_ReceiverFixture.root(h)?, b)?
    let max = U64.max_value()
    let c = _TestTransportFixture(h, s, max)?
    try
      c.feed(_WideRecovery.prefix(limit))
      c.feed(hello.trim(0, limit - 1))
      c.io.idle(h)
      c.feed(hello.trim(limit - 1))
      h.assert_eq[USize](1, c.port.replies.size())
      let reply = c.wire.reply(c.body(0)?)? as _ReceiverState
      _CheckManifest.check(h, b, max, None, None, reply.state)?
      c.t.closed()
      c.failed("connection lost")?
      _Resolution.check(h, s, max, 0, None)?
    else error
    then c.t.dispose()
    end

  fun _invalid(h: pt.TestHelper, op: String) ? =>
    let s = _History(_ReceiverFixture.root(h)?)?
    let c = _TestTransportFixture(h, s)?
    try
      match op
      | "empty" | "bad" =>
        let data: _Bytes =
          if op == "bad" then [0; 0; 0; 1; 0] else [0; 0; 0; 0] end
        c.feed(data)
        let err = c.result()? as _ReceiverFailure
        h.assert_true(err.reason is _LedgerInvalid)
        h.assert_true(err.rejection is None)
      | "oversized" =>
        c.feed(_WideRecovery.prefix(_ReceiverProtocol.hello() + 1))
        c.failed("invalid frame")?
      else
        let hello = _Join(c.wire.hello()?)
        let cut = if op == "header" then USize(3) else hello.size() - 1 end
        c.feed(hello.trim(0, cut))
        h.assert_true(c.t.link.partial.active())
        c.t.closed()
        c.failed("connection lost")?
      end
      h.assert_eq[USize](0, c.port.attempts.size())
      h.assert_false(c.io.tried("fence-create"))
      c.retired()?
      _ReceiverFixture.check(h, s.dir, _ReceiverFixture.id())?
    else error
    then c.t.dispose()
    end

  fun _suffix(h: pt.TestHelper, op: String, n: USize) ? =>
    let s = _History(_ReceiverFixture.root(h)?)?
    let c = _TestTransportFixture(h, s)?
    try
      let r = c.empty()?
      let chunks =
        match op
        | "hello" => c.wire.hello()?
        | "prepare" =>
          c.start()?
          c.prepare(r)?
        | "commit" =>
          c.start()?
          c.request(c.prepare(r)?)
          c.commit(r)?
        else
          c.start()?
          let state = c.state()?
          c.request(c.live.finish(state)?)
          c.live.confirm(state)?
        end
      _reject(h, c, chunks, n)?
      match op
      | "hello" => _ReceiverFixture.check(h, s.dir, _ReceiverFixture.id())?
      | "commit" =>
        _Resolution.check(h, s, 3, 0, _LedgerPrepared(r), _AtAttempt)?
      else _Resolution.check(h, s, 3, 0, None)?
      end
    else error
    then c.t.dispose()
    end

  fun _resolution(h: pt.TestHelper, commit: Bool) ? =>
    let s = _History(_ReceiverFixture.root(h)?)?
    let first = _TestTransportFixture(h, s)?
    let r =
      try
        let receipt = first.empty()?
        first.start()?
        first.request(first.prepare(receipt)?)
        receipt
      else error
      then first.t.dispose()
      end
    let c = _TestTransportFixture(h, s, 4)?
    try
      c.hello(None, _LedgerPrepared(r))?
      _reject(h, c, c.decision(if commit then r end)?, 1)?
      _Resolution.check(h, s, 4, 0, _LedgerPrepared(r), _AtAttempt)?
    else error
    then c.t.dispose()
    end

  fun _reject(
    h: pt.TestHelper,
    c: _TestTransportFixture,
    chunks: Array[ByteSeq] val,
    n: USize)
    ?
  =>
    let calls = c.port.attempts.size()
    let frame = _Join(chunks)
    let extra = if n == 0 then frame else frame.trim(0, n) end
    c.io.reset()
    c.feed(_Join([frame; extra]))
    c.failed("unexpected message")?
    h.assert_eq[USize](calls, c.port.attempts.size())
    h.assert_eq[USize](0, c.port.closes)
    c.io.idle(h)
    c.retired()?
