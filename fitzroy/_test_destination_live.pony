use pt = "pony_test"

class \nodoc\ iso _TestDestinationLive is pt.UnitTest
  fun name(): String => "committed/coord/destination/live"

  fun apply(h: pt.TestHelper) =>
    for (i, count) in _CutExample.counts().pairs() do
      try
        let f = _TestDestination(h, i)?
        try
          f.connect(true)?
          for text in _CutExample.inputs().values() do f.input(text, true)? end
          h.assert_eq[U64](count, f.sequence)
          f.checkpoint()?
          f.input("/")?
          f.checkpoint()?
          f.input("/x")?
          f.checkpoint()?
          let expected: Array[(U64, String)] val =
            [(2, ""); (2, ""); (2, "\x00z=1"); (4, "\x00x=3"); (7, "\x00x=4")]
          h.assert_eq[USize](expected.size(), f.records.size())
          for (j, pair) in expected.pairs() do
            (let frame, let value) = f.records(j)?
            h.assert_eq[U64](pair._1, frame)
            h.assert_eq[String](pair._2, value)
          end
          f.drain(7)?
          h.assert_eq[USize](0, f.s.target.cancelled)
          h.assert_eq[USize](0, f.s.aborts)
        else error
        then f.dispose()
        end
      else h.fail("destination at cut " + i.string())
      end
    end

class \nodoc\ iso _TestDestinationRestore is pt.UnitTest
  fun name(): String => "committed/coord/destination/restore"

  fun apply(h: pt.TestHelper) ? =>
    for mode in ["replace"; "discard"].values() do
      let old = _TestReconciliationFixture(h, mode)?
      let f = _TestDestination(h where old = old)?
      try
        f.negotiate()?
        let first = f.s.task as _ListenerTask
        f.s.step()?
        h.assert_true(f.s.task isnt first)
        h.assert_true(f.s.decision is None)
        f.activate()?
        old.files(old.roll, false)?
        let ready = f.ready()?
        old.files(old.roll, false)?
        f.progress(ready)
        old.files(old.roll, true)?
        let reply = f.s.reply()? as _PairReconciled
        let w = f.source as _WaitingConnector
        f.source = _PairConnector(w.accept(reply) as _ReconciledConnector)?
        f.drain(if old.roll then 2 else 1 end)?
      else
        h.fail("owner recovery " + mode)
        error
      then f.dispose()
      end
    end

class \nodoc\ iso _TestDestinationEvidence is pt.UnitTest
  fun name(): String => "committed/coord/destination/evidence"

  fun apply(h: pt.TestHelper) ? =>
    for mode in ["ok"; "epoch"; "sequence"].values() do
      let f = _TestDestination(h, 6)?
      let s = f.s
      try
        f.connect()?
        f.input("/")?
        let c = f.source as _PairConnector
        var action = c.start("/x".array())
        var steps: USize = 0
        while (action is _WorkerPending) and (steps < 64) do
          action = c.resume()
          steps = steps + 1
        end
        let parts = action as Array[ByteSeq] val
        f.owner.receive(recover iso _Join(parts).clone() end)
        s.run()?
        let rec = s.target.commands.shift()? as _WorkerRecord
        h.assert_eq[U64](2, rec.frame)
        s.mode = "delay"
        s.tick(8, 0)?
        let out = f.client.peer.worker.record(rec.frame, rec.chunks)
        let turn = _OutputTurn(f.client.answer(out)? as _OutputCredited)
        f.owner.output(h, turn)
        s.run()?
        h.assert_eq[USize](0, s.sent.size())
        f.owner.sent_id(s.id)
        let credit = s.reply()? as _CoordCredit
        h.assert_eq[U64](1, credit.sequence)
        match mode
        | "ok" => f.feed(_CoordBusy(8, 1))?
        | "epoch" => f.feed(_CoordBusy(7, 1))?
        | "sequence" => f.feed(_CoordBusy(8, 0))?
        end
        if mode == "ok" then
          f.owner.sent_id(s.id)
          h.assert_eq[USize](0, s.target.cancelled)
          h.assert_eq[USize](0, s.aborts)
        else
          h.assert_eq[USize](1, s.target.cancelled)
          h.assert_eq[USize](1, s.aborts)
        end
        f.held()
      else
        h.fail("heartbeat " + mode)
        error
      then f.dispose()
      end
    end
