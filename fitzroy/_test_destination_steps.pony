use pt = "pony_test"

class \nodoc\ iso _TestDestinationSteps is pt.UnitTest
  fun name(): String => "committed/coord/destination/steps"

  fun apply(h: pt.TestHelper) ? =>
    _retry(h)?
    _resume(h)?
    _publish(h)?

  fun _retry(h: pt.TestHelper) ? =>
    let f = _TestDestination(h)?
    try
      f.negotiate(false, true, true)?
      f.held()
      h.assert_eq[USize](0, f.s.sent.size())
      f.s.mode = "inline"
      f.owner.writable()
      let reason = "checkpoint / authorization mismatch"
      h.assert_eq[String](reason, (f.s.reply()? as _CoordReject).reason)
      h.assert_eq[USize](0, f.s.sent.size())
      h.assert_eq[String](reason, f.result()?.failure as String)
    else error
    then f.dispose()
    end

  fun _resume(h: pt.TestHelper) ? =>
    let f = _TestDestination(h)?
    try
      f.connect()?
      let c = f.source as _PairConnector
      let input = c.start("/xy".array()) as Array[ByteSeq] val
      f.owner.receive(recover iso _Join(input).clone() end)
      f.s.step()?
      h.assert_eq[USize](0, f.s.target.commands.size())
      f.s.tick(8, 0)?
      f.s.step()?
      h.assert_eq[USize](1, f.s.target.commands.size())
      h.assert_true(f.s.task is None)
    else error
    then f.dispose()
    end

  fun _publish(h: pt.TestHelper) ? =>
    let f = _TestDestination(h)?
    try
      f.connect()?
      f.input("/xy z")?
      f.prepare()?
      let n = f.io.done.size()
      f.s.step()?
      h.assert_eq[USize](n + 1, f.io.done.size())
      h.assert_eq[String]("step", f.io.done(n)?)
      h.assert_true(f.s.task isnt None)
      h.assert_eq[USize](0, f.s.sent.size())
      f.s.tick(8, 1)?
      f.s.run()?
      f.s.reply()? as _CoordPrepared
    else error
    then f.dispose()
    end
