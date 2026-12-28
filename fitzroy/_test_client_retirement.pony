use net = "net"
use pt = "pony_test"

class \nodoc\ iso _TestClientRetirement is pt.UnitTest
  fun name(): String => "ledger/client/retirement"

  fun apply(h: pt.TestHelper) ? =>
    for reason in
      [ as net.ConnectionFailureReason: net.ConnectionFailedDNS
        net.ConnectionFailedTCP; net.ConnectionFailedSSL
        net.ConnectionFailedTimeout; net.ConnectionFailedTimerError ].values()
    do
      let c = _TestClientFixture(h)?
      c.t.connection_failed(reason)
      h.assert_true(c.result()? is reason)
      h.assert_eq[USize](0, c.port.attempts.size())
      c.retired()?
    end
    for phase in ["silent"; "failure"; "closed"].values() do
      let c = _TestClientFixture(h)?
      c.port.on_abort = phase
      if phase == "closed" then c.t.connected() end
      _cancel(c)?
    end
    for op in ["hello"; "resolve"; "data"; "prepare"; "commit"; "end"]
      .values()
    do
      for cancel in [true; false].values() do
        let c = _TestClientFixture(h)?
        let bytes = _ClientAwait(c, op)?
        c.feed(bytes.trim(0, bytes.size() - 1))
        if cancel then _cancel(c)?
        else
          c.t.closed()
          c.failed("connection lost")?
        end
      end
    end
    _close(h)?

  fun _cancel(c: _TestClientFixture) ? =>
    c.t.dispose()
    c.h.assert_true(c.result()? is _OutputCancelled)
    c.h.assert_eq[USize](1, c.port.aborts)
    c.retired()?

  fun _close(h: pt.TestHelper) ? =>
    let duplicate = _TestClientFixture(h)?
    duplicate.t.connected()
    duplicate.t.connected()
    duplicate.failed("duplicate connection")?
    let lost = _TestClientFixture(h)?
    lost.port.mode = "lost"
    lost.t.connected()
    lost.failed("connection lost")?
    h.assert_eq[USize](0, lost.port.aborts)
    let idle = _TestClientFixture(h)?
    idle.ready()?
    idle.t.closed()
    idle.failed("connection lost")?
    for cancel in [true; false].values() do
      let c = _TestClientFixture(h)?
      let bytes = _ClientAwait(c, "end")?
      c.port.mode = "delay"
      c.feed(bytes)
      c.t.sent_id(c.port.id - 1)
      h.assert_eq[USize](0, c.port.closes)
      if cancel then _cancel(c)?
      else
        c.t.closed()
        c.failed("connection lost")?
      end
    end
    let stopping = _TestClientFixture(h)?
    stopping.drain()?
    _cancel(stopping)?
    let inline = _TestClientFixture(h)?
    inline.port.inline_close = true
    inline.drain()?
    h.assert_eq[USize](1, inline.port.closes)
    h.assert_true(inline.result()? is _OutputFinished)
    inline.retired()?
