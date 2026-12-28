use pt = "pony_test"

class \nodoc\ iso _TestConnectorCredit is pt.UnitTest
  fun name(): String => "committed/coord/connector/credit"

  fun apply(h: pt.TestHelper) =>
    for mode in
      [ "early"; "idle"; "epoch"; "gap"; "credit"; "start"; "prepare"
        "resume"; "pending-end"; "pending-prepare"; "pending-start"
        "waiting-end"; "limit"; "trace"; "filtered" ].values()
    do
      try
        let f = _TestConnectorRun(h)?
        try _credit(f, mode)?
        else error
        then f.dispose()?
        end
      else h.fail("connector credit failed at " + mode)
      end
    end

  fun _credit(f: _TestConnectorRun, mode: String) ? =>
    let c = f.c
    let one = _CoordCredit(8, 1)
    match mode
    | "early" => c.credit(one) as String
    | "idle" => c.resume() as String
    | "limit" => _limit(f)?
    | "filtered" =>
      f.input("/")?
      f.h.assert_eq[U64](0, f.l.sequence)
      c.finish() as String
    else
      c.start("/xy".array()) as _WorkerPending
      if mode.at("pending-") then
        match mode
        | "pending-start" => c.start([]) as String
        | "pending-end" => c.finish() as String
        else c.prepare() as String
        end
        c.resume() as String
      else
        c.resume() as _WorkerPending
        let chunks = c.resume() as Array[ByteSeq] val
        let credit = f.l.transfer(_CutExample.unpack(chunks)?)?
        match mode
        | "epoch" => c.credit(_CoordCredit(7, 1)) as String
        | "gap" => c.credit(_CoordCredit(8, 2)) as String
        | "start" => c.start([]) as String
        | "prepare" => c.prepare() as String
        | "resume" => c.resume() as String
        | "waiting-end" => c.finish() as String
        else
          c.credit(credit) as _WorkerPending
          let second = c.resume() as Array[ByteSeq] val
          let next = f.l.transfer(_CutExample.unpack(second)?)?
          if mode == "credit" then
            c.credit(credit) as String
            c.credit(next) as String
          else
            c.credit(next) as _WorkerPending
            c.resume() as _WorkerPending
            let idle = c.resume() as _WorkerIdle
            f.h.assert_eq[U64](1, idle.position)
            return
          end
        end
      end
    end
    f.h.assert_eq[U64](0, c.saved())
    c.credit(one) as String
    c.prepare() as String
    c.finish() as String

  fun _limit(f: _TestConnectorRun) ? =>
    let c = f.c
    c.start("/xxxxxxxxx".array()) as _WorkerPending
    c.resume() as _WorkerPending
    var remaining: USize = 8
    while remaining > 0 do
      let chunks = c.resume() as Array[ByteSeq] val
      let credit = f.l.transfer(_CutExample.unpack(chunks)?)?
      c.credit(credit) as _WorkerPending
      remaining = remaining - 1
    end
    f.h.assert_eq[String](
      "stage 2 / Letters / output limit 8", c.resume() as String)
