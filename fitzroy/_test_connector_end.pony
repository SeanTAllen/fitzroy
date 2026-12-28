use pt = "pony_test"

class \nodoc\ iso _TestConnectorEnd is pt.UnitTest
  fun name(): String => "committed/coord/connector/end"

  fun apply(h: pt.TestHelper) =>
    for mode in
      [ "epoch"; "sequence"; "count"; "early"; "duplicate"; "genesis"
        "after"; "last"; "last-start"; "max"; "max-start" ].values()
    do
      let epoch: U64 = if mode.at("last") then U64.max_value() else 8 end
      try
        let old = if mode.at("max") then _TestPairRoots.last(h)? end
        let f = _TestConnectorRun(h where epoch = epoch, old = old)?
        try _check(f, mode)?
        else error
        then f.dispose()?
        end
      else h.fail("connector end failed at " + mode)
      end
    end

  fun _check(f: _TestConnectorRun, mode: String) ? =>
    let c = f.c
    match mode
    | "genesis" | "last" | "max" =>
      f.drain()?
      return
    | "last-start" | "max-start" =>
      f.h.assert_eq[String]("peer / worker exhausted", c.start([]) as String)
    | "after" =>
      let done = f.l.finish(c.finish() as _CoordEnd)?
      let confirm = c.drained(done) as _CoordConfirm
      f.l.worker.confirm(confirm) as _StepDone
      c.start("/x".array()) as String
    | "early" => c.drained(_CoordDrained(8, 0, 0)) as String
    | "duplicate" =>
      c.finish() as _CoordEnd
      c.finish() as String
    else
      f.first()?
      f.barrier(1)?
      let done = f.l.finish(c.finish() as _CoordEnd)?
      let epoch: U64 = if mode == "epoch" then 7 else done.epoch end
      let seq: U64 = if mode == "sequence" then 5 else done.sequence end
      let count: U64 = if mode == "count" then 4 else done.count end
      c.drained(_CoordDrained(epoch, seq, count)) as String
      c.drained(done) as String
    end
    c.finish() as String
    c.drained(_CoordDrained(8, 0, 0)) as String
