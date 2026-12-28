use pt = "pony_test"

class \nodoc\ iso _TestConnectorBarrier is pt.UnitTest
  fun name(): String => "committed/coord/connector/barrier"

  fun apply(h: pt.TestHelper) =>
    for mode in
      [ "empty"; "repeat"; "before"; "epoch"; "cp"; "digest"; "entries"
        "bytes"; "overlap"; "ack-epoch"; "ack-cp"; "late"; "again"
        "early"; "pending"; "commit"; "end" ].values()
    do
      try
        let f = _TestConnectorRun(h)?
        try _check(f, mode)?
        else error
        then f.dispose()?
        end
      else h.fail("connector barrier failed at " + mode)
      end
    end

  fun _check(f: _TestConnectorRun, mode: String) ? =>
    let c = f.c
    let valid = _CoordCommitted(8, 1)
    var saved: U64 = 0
    match mode
    | "empty" => c.prepare() as String
    | "before" => c.step() as String
    else
      f.first()?
      match mode
      | "repeat" =>
        f.barrier(1)?
        saved = 5
        c.prepare() as String
      | "early" =>
        c.prepare() as _CoordPrepare
        c.committed(valid) as String
      | "overlap" =>
        c.prepare() as _CoordPrepare
        c.prepare() as String
      | "ack-epoch" | "ack-cp" | "late" | "again" | "end" | "commit" =>
        (let done, _) = f.publish()?
        match mode
        | "ack-epoch" => c.committed(_CoordCommitted(7, 1)) as String
        | "ack-cp" => c.committed(_CoordCommitted(8, 2)) as String
        | "commit" => c.start([]) as String
        | "end" => c.finish() as String
        else
          f.h.assert_eq[U64](5, c.committed(done) as U64)
          saved = 5
          if mode == "late" then
            f.input("/")?
            f.publish(2)?
          end
          c.committed(done) as String
        end
      else
        (_, let p, _) = f.prepare()?
        match mode
        | "epoch" => c.prepared(_CoordPrepared(7, 1, p.digest)) as String
        | "cp" => c.prepared(_CoordPrepared(8, 2, p.digest)) as String
        | "digest" => c.prepared(_CoordPrepared(8, 1, [])) as String
        | "entries" => c.prepared(p, 0, 1) as String
        | "bytes" => c.prepared(p, 1, 0) as String
        | "pending" =>
          c.prepared(p) as _StepProgress
          c.prepared(p) as String
        end
        if mode != "pending" then
          _TestEpoch.file(f.h, f.roots.c, "pair.pending", None)?
        end
      end
    end
    c.step() as String
    c.committed(valid) as String
    c.committed(_CoordCommitted(8, 2)) as String
    c.start([]) as String
    f.h.assert_eq[U64](saved, c.saved())
