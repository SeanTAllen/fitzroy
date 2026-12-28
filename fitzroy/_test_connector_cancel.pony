use pt = "pony_test"

class \nodoc\ iso _TestConnectorCancel is pt.UnitTest
  fun name(): String => "committed/coord/connector/cancel"

  fun apply(h: pt.TestHelper) =>
    for mode in ["cancel"; "close"; "same"; "dispose"; "write"].values() do
      let fault =
        if (mode == "cancel") or (mode == "write") then mode
        else "close"
        end
      try
        let f = _TestConnectorRun(h where fault = fault)?
        try _check(f, mode)?
        else error
        then f.dispose(mode != "dispose")?
        end
        let roots = _TestPairRoots.reopen(h, f.roots, None, None)
        let retry = _TestConnectorRun(h, 6, 9 where old = roots)?
        try retry.drain()? else error then retry.dispose()? end
      else h.fail("connector cancellation at " + mode)
      end
    end

  fun _check(f: _TestConnectorRun, mode: String) ? =>
    f.first()?
    let c = f.c
    let h = f.h
    (_, let p, _) = f.prepare()?
    let close = "checkpoint / storage / close pending failed"
    if mode == "write" then
      let err = c.prepared(p) as String
      h.assert_eq[String]("checkpoint / storage / write pending failed", err)
      h.assert_eq[String](err, c.step() as String)
    else
      c.prepared(p, 1, 1) as _StepProgress
      c.step() as _StepProgress
      if mode == "dispose" then
        h.assert_eq[String](close, c.dispose() as String)
      else
        let first = if mode == "same" then close else "lost peer" end
        let expected =
          if mode == "close" then first + " / " + close else first end
        h.assert_eq[String](expected, c.stop(first))
        h.assert_eq[String](expected, c.stop("again"))
        h.assert_eq[String](expected, c.step() as String)
      end
    end
    h.assert_eq[USize](1, f.roots.io.closes)
    c.step() as String
    c.committed(_CoordCommitted(8, 1)) as String
    h.assert_eq[U64](0, c.saved())
