use pt = "pony_test"
use time = "time"

class \nodoc\ iso _TestTransportTermination is pt.UnitTest
  fun name(): String => "ledger/transport/termination"

  fun apply(h: pt.TestHelper) ? =>
    for op in
      [ "cancel"; "early"; "duplicate"; "start"; "hello"; "ready"; "credit"
        "prepared"; "committed"; "drained"; "extra"; "dispose" ].values()
    do
      _stop(h, op)?
    end
    for op in
      [ "inline"; "lost"; "disconnect"; "refuse"; "delay"; "retry"
        "input"; "cancel"; "close"; "expire"; "storage"; "extra" ].values()
    do
      _reject(h, op)?
    end

  fun _stop(h: pt.TestHelper, op: String) ? =>
    let s = _History(_ReceiverFixture.root(h)?)?
    let c = _TestTransportFixture(h, s where autostart = false)?
    let t = c.t
    try
      match op
      | "cancel" =>
        t.dispose()
        c.failed("cancelled")?
      | "early" =>
        c.request(c.wire.hello()?)
        c.failed("unexpected message")?
      | "duplicate" =>
        t.started()
        t.started()
        c.failed("duplicate start")?
      else
        t.started()
        _advance(c, op)?
        if op == "extra" then
          c.feed([0])
          c.failed("unexpected message")?
        elseif op == "dispose" then
          t.dispose()
          c.failed("cancelled")?
        else
          t.closed()
          c.failed("connection lost")?
        end
      end
      c.retired()?
    else error
    then t.dispose()
    end

  fun _advance(c: _TestTransportFixture, op: String) ? =>
    match op
    | "start" => None
    | "hello" => c.hello()?
    | "ready" => c.start()?
    | "credit" =>
      c.start()?
      let key = _LedgerRequest(c.s.binding, 3, 1)
      c.request(c.live.data(key, 1, 1, 1, [])?)
    | "prepared" | "committed" =>
      c.start()?
      let r = c.empty()?
      c.request(c.prepare(r)?)
      if op == "committed" then c.request(c.commit(r)?) end
    else
      c.start()?
      let state = c.state()?
      c.request(c.live.finish(state)?)
      if op != "drained" then c.request(c.live.confirm(state)?) end
    end

  fun _reject(h: pt.TestHelper, op: String) ? =>
    let s = _History(_ReceiverFixture.root(h)?)?
    let c = _TestTransportFixture(h, s where quota' = 0)?
    try
      c.start()?
      let p = c.port
      let t = c.t
      let storage = op == "storage"
      let chunks =
        if storage then
          let r = c.empty()?
          c.request(c.prepare(r)?)
          c.io.arm("head-publish")
          c.commit(r)?
        else
          let k = _LedgerRequest(s.binding, 3, 1)
          c.live.data(k, 1, 2, 1, [])?
        end
      p.mode =
        match op
        | "input" | "cancel" => "delay"
        | "expire" | "close" | "extra" => "inline"
        | "retry" => "refuse"
        | "storage" => "disconnect"
        else op
        end
      p.inline_close = op == "inline"
      let prior = p.replies.size()
      c.request(chunks)
      h.assert_false(p.locked(prior)?)
      _complete(c, op)?
      let err = c.result()? as _ReceiverFailure
      if storage then
        h.assert_true(c.io.hit and c.io.completed("head-rename"))
        h.assert_true(err.reason is _ReceiverStorageFailure)
        h.assert_true(err.detail.contains("checkpoint 1"))
        _Resolution.check(h, s, 3, 1, None)?
      else
        h.assert_true(err.reason is _LedgerExhausted)
        h.assert_true(err.detail.contains("quota 0"))
        _Resolution.check(h, s, 3, 0, None)?
      end
      let sent = (op != "disconnect") and (op != "refuse") and (not storage)
      if sent then
        h.assert_eq[USize](prior + 1, p.replies.size())
        let response = c.wire.reply(c.body(prior)?)? as _ReceiverReject
        h.assert_is[_ReceiverReason](err.reason, response.reason)
      else h.assert_eq[USize](prior, p.replies.size())
      end
      c.retired()?
    else error
    then c.t.dispose()
    end

  fun _complete(c: _TestTransportFixture, op: String) ? =>
    let t = c.t
    match op
    | "refuse" | "delay" =>
      t.expired(t.link.write_timer.current as time.Timer tag, true)
    | "input" => c.feed([0])
    | "cancel" => t.dispose()
    | "retry" | "expire" | "close" | "extra" =>
      if op == "retry" then
        c.port.mode = "inline"
        t.writable()
      end
      c.h.assert_eq[USize](1, c.port.closes)
      c.h.assert_eq[USize](0, c.port.results.size())
      c.h.assert_false(t.link.stopped)
      let timer = t.link.wait.current as time.Timer tag
      match op
      | "expire" =>
        t.expired(timer, true)
        c.h.assert_eq[USize](1, c.port.aborts)
      | "extra" =>
        c.feed([0])
        c.h.assert_eq[USize](1, c.port.aborts)
      else
        t.closed()
        c.h.assert_eq[USize](0, c.port.aborts)
      end
    end
