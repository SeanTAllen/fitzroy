use pt = "pony_test"

class \nodoc\ iso _TestListenerFailure is pt.UnitTest
  fun name(): String => "committed/coord/listener/failure"

  fun apply(h: pt.TestHelper) =>
    for mode in
      [ "close"; "same"; "prepared"; "promote"; "write"; "sync"; "overlap"
        "budget"; "bytes"; "dispose"; "cancel" ].values()
    do
      let prefix = if mode == "promote" then "promote-" else "prepare-" end
      let fault =
        match mode
        | "promote" => "rename"
        | "same" | "dispose" => "close"
        else mode
        end
      try
        let f = _TestListenerRun(h, 3, fault, prefix)?
        try _check(f, mode)?
        else error
        then f.dispose(mode != "dispose")?
        end
      else h.fail("listener failure at " + mode)
      end
    end

  fun _check(f: _TestListenerRun, mode: String) ? =>
    f.first()?
    let h = f.h
    let w = f.worker
    let closed = "checkpoint / storage / close pending failed"
    let msg = _CoordCommit(8, 1)
    f.vote(1, 5)?
    let err =
      match mode
      | "budget" => w.output(f.turn, 0, 1) as String
      | "bytes" => w.output(f.turn, 1, 0) as String
      | "write" => w.output(f.turn) as String
      else
        w.output(f.turn, 1, 1) as _StepProgress
        w.step() as _StepProgress
        match mode
        | "sync" =>
          var reason: (String | None) = None
          var remaining: USize = 64
          while (reason is None) and (remaining > 0) do
            remaining = remaining - 1
            match w.step()
            | let failure: String => reason = failure
            | let _: _CoordPrepared => error
            end
          end
          reason as String
        | "dispose" =>
          h.assert_eq[String](closed, w.dispose() as String)
          h.assert_eq[USize](1, f.io.closes)
          w.step() as String
          return
        | "overlap" => w.commit(msg) as String
        | "cancel" => w.stop("peer closed")
        | "same" => w.settled(closed) as String
        | "close" => w.settled("client failed") as String
        else
          let data = f.prepared()?
          let result =
            if mode == "prepared" then w.stop("peer closed")
            else w.commit(msg) as String
            end
          _TestEpoch.file(h, f.disk, "pair.prepared", data)?
          _TestEpoch.file(h, f.disk, "pair.current", None)?
          result
        end
      end
    let expected =
      match mode
      | "budget" | "bytes" => "checkpoint / write / invalid budget"
      | "write" => "checkpoint / storage / write pending failed"
      | "sync" => "checkpoint / storage / sync pending failed"
      | "same" => closed
      | "close" => "client failed / " + closed
      | "overlap" => "peer / unexpected listener commit"
      | "promote" => "checkpoint / storage / rename failed"
      else "peer closed"
      end
    h.assert_eq[String](expected, err, mode)
    h.assert_eq[String](err, w.stop("again"))
    h.assert_eq[String](err, w.settled(_OutputFinished) as String)
    h.assert_eq[String](err, w.commit(msg) as String)
    h.assert_eq[String](err, w.step() as String)
    let closes: USize =
      if (mode == "budget") or (mode == "bytes") or (mode == "promote") then
        0
      else 1
      end
    h.assert_eq[USize](closes, f.io.closes)
