use pt = "pony_test"

class \nodoc\ iso _TestListenerGates is pt.UnitTest
  fun name(): String => "committed/coord/listener/gates"

  fun apply(h: pt.TestHelper) =>
    for mode in
      [ "epoch"; "sequence"; "stale"; "resume"; "credit"; "duplicate"
        "await"; "pending"; "pending-end"; "pending-data"; "pull"
        "overlap"; "paused"; "barrier"; "successor"; "position"
        "strict"; "repeat"; "floor"; "busy"; "before-vote" ].values()
    do
      let index: USize =
        if (mode == "strict") or mode.at("pending") or (mode == "pull") then
          0
        else 6
        end
      try
        let f = _TestListenerRun(h, index)?
        try _check(f, mode)?
        else error
        then f.dispose()?
        end
      else h.fail("listener gate failed at " + mode)
      end
    end

  fun _body(send: _Transfer, frame: U64): _Bytes ? =>
    _CutExample.unpack(send(["body"], frame) as Array[ByteSeq] val)?

  fun _check(f: _TestListenerRun, mode: String) ? =>
    let w = f.worker
    let h = f.h
    let sender = _Transfer.for_epoch(8)?
    let ok = _CoordPrepare(8, 1, 5)
    match mode
    | "epoch" => w.transfer(_body(_Transfer.for_epoch(7)?, 1)?) as String
    | "sequence" =>
      _body(sender, 1)?
      w.transfer(_body(sender, 2)?) as String
    | "resume" => w.resume() as String
    | "credit" => w.output(_OutputTurn(_OutputCredited)) as String
    | "pending" | "pending-end" | "pending-data" | "pull" =>
      let source = f.source as _Driver
      let chunks = source.start("/xy".array()) as Array[ByteSeq] val
      w.transfer(_CutExample.unpack(chunks)?) as _WorkerPending
      match mode
      | "pending" => w.prepare(_CoordPrepare(8, 1, 1)) as String
      | "pending-end" =>
        w.finish(_CoordEnd(8, 0, 0)) as String
        w.settled(_OutputFinished) as String
      | "pending-data" => w.transfer(_CutExample.unpack(chunks)?) as String
      else
        _pull(f)?
        return
      end
    | "stale" | "duplicate" | "overlap" | "busy" | "await" =>
      f.transfer(_body(sender, 1)?)?
      if mode == "duplicate" then
        w.output(f.turn) as String
      else
        let record = w.transfer(_body(sender, 1)?) as _WorkerRecord
        h.assert_is[_OutputTurn](f.turn, record.turn)
        match mode
        | "stale" => w.output(f.turn) as String
        | "await" => w.resume() as String
        | "busy" => w.prepare(ok) as String
        else w.transfer(_body(sender, 2)?) as String
        end
      end
    else
      f.first()?
      match mode
      | "barrier" => w.prepare(_CoordPrepare(7, 1, 5)) as String
      | "successor" => w.prepare(_CoordPrepare(8, 2, 5)) as String
      | "strict" => w.prepare(_CoordPrepare(8, 1, 6)) as String
      | "position" => w.prepare(_CoordPrepare(8, 1, 3)) as String
      | "before-vote" =>
        w.prepare(ok) as _WorkerPrepare
        w.step() as String
      | "paused" =>
        f.write()?
        w.prepare(ok) as String
      else
        f.barrier(1, 5)?
        if mode == "repeat" then
          w.prepare(_CoordPrepare(8, 2, 5)) as String
        else
          f.barrier(2, 6)?
          var n: U64 = 0
          while n < f.sequence do
            _body(sender, 4)?
            n = n + 1
          end
          w.transfer(_body(sender, 6)?) as String
        end
      end
    end
    w.prepare(ok) as String
    w.output(_OutputTurn(_OutputCredited)) as String
    w.step() as String

  fun _pull(f: _TestListenerRun) ? =>
    let w = f.worker
    let h = f.h
    let output = f.client.peer.worker
    // The first word starts a second iterator. Each iterator also needs
    // its own pull to report exhaustion.
    w.resume() as _WorkerPending
    var remaining: USize = 2
    while remaining > 0 do
      remaining = remaining - 1
      let record = w.resume() as _WorkerRecord
      h.assert_is[_OutputTurn](f.turn, record.turn)
      h.assert_eq[U64](1, record.frame)
      h.assert_eq[USize](0, record.chunks.size())
      let action = output.record(record.frame, record.chunks)
      f.turn = _OutputTurn(f.client.answer(action)? as _OutputCredited)
      w.output(f.turn) as _WorkerPending
    end
    w.resume() as _WorkerPending
    let credit = w.resume() as _CoordCredit
    h.assert_eq[U64](8, credit.epoch)
    h.assert_eq[U64](1, credit.sequence)
