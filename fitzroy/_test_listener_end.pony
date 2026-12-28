use pt = "pony_test"

class \nodoc\ iso _TestListenerEnd is pt.UnitTest
  fun name(): String => "committed/coord/listener/end"

  fun apply(h: pt.TestHelper) =>
    for mode in
      [ "genesis"; "last"; "last-data"; "last-prepare"; "early"; "cancel"
        "fail"; "before-close"; "duplicate"; "settled"
        "end-epoch"; "end-sequence"; "end-count"
        "confirm-epoch"; "confirm-sequence"; "confirm-count"; "filtered"
        "uncommitted" ].values()
    do
      let epoch: U64 = if mode.at("last") then U64.max_value() else 8 end
      let index: USize = if mode == "uncommitted" then 0 else 6 end
      try
        let f = _TestListenerRun(h, index where epoch' = epoch)?
        try _end(f, mode)?
        else error
        then f.dispose()?
        end
      else h.fail("listener end failed at " + mode)
      end
    end

  fun _end(f: _TestListenerRun, mode: String) ? =>
    let w = f.worker
    let epoch = f.epoch
    let h = f.h
    let endp = _CoordEnd(epoch, 0, 0)
    let msg = _CoordConfirm(epoch, 0, 0)
    match mode
    | "genesis" | "last" =>
      f.drain(0)?
      w.confirm(msg) as _StepDone
      return
    | "last-data" =>
      let send = _Transfer.for_epoch(epoch)?
      let body = _CutExample.unpack(send([], 1) as Array[ByteSeq] val)?
      h.assert_eq[String](
        "output / worker exhausted", w.transfer(body) as String)
    | "last-prepare" => w.prepare(_CoordPrepare(epoch, 1, 1)) as String
    | "early" =>
      h.assert_eq[String](
        "output / unexpected finish", w.settled(_OutputFinished) as String)
    | "cancel" =>
      w.finish(endp) as _WorkerFinish
      w.stop("lost peer")
      h.assert_eq[String]("lost peer", w.settled(_OutputFinished) as String)
    | "fail" =>
      w.finish(endp) as _WorkerFinish
      let err = _OutputFailure("end", _LedgerConflict)
      h.assert_eq[String](err.description(), w.settled(err) as String)
    | "duplicate" =>
      w.finish(endp) as _WorkerFinish
      w.finish(endp) as String
    | "settled" =>
      f.drain(0)?
      w.settled(_OutputFinished) as String
    | "before-close" =>
      w.finish(endp) as _WorkerFinish
      w.confirm(msg) as String
    | "uncommitted" =>
      f.input("/")?
      h.assert_eq[USize](0, f.records.size())
      h.assert_eq[U64](1, f.sequence)
      w.finish(_CoordEnd(8, 1, 0)) as String
    else
      f.first()?
      f.barrier(1, 5)?
      f.input("/")?
      f.barrier(2, 6)?
      h.assert_eq[U64](4, f.sequence)
      if mode.at("end-") then
        let ep: U64 = if mode == "end-epoch" then 7 else 8 end
        let seq: U64 = if mode == "end-sequence" then 6 else 4 end
        let count: U64 = if mode == "end-count" then 7 else 6 end
        w.finish(_CoordEnd(ep, seq, count)) as String
      else
        f.drain(6)?
        if mode == "filtered" then
          w.confirm(_CoordConfirm(8, 4, 6)) as _StepDone
          return
        end
        let ep: U64 = if mode == "confirm-epoch" then 7 else 8 end
        let seq: U64 = if mode == "confirm-sequence" then 6 else 4 end
        let count: U64 = if mode == "confirm-count" then 7 else 6 end
        w.confirm(_CoordConfirm(ep, seq, count)) as String
      end
    end
    w.settled(_OutputFinished) as String
    w.confirm(msg) as String
    w.confirm(_CoordConfirm(8, 4, 6)) as String
