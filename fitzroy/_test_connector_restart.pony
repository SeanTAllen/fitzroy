use pt = "pony_test"

class \nodoc\ iso _TestConnectorRestart is pt.UnitTest
  fun name(): String => "committed/coord/connector/restart"

  fun apply(h: pt.TestHelper) =>
    for i in [as USize: 0; 6].values() do
      for mode in ["rename"; "confirm"; "lost"].values() do
        try _restart(h, i, mode)?
        else h.fail("restart failed at " + i.string() + " / " + mode)
        end
      end
    end

  fun _interrupt(f: _TestConnectorRun, mode: String)
    : (_LedgerReceipt, _Bytes, _Bytes) ?
  =>
    let h = f.h
    f.first()?
    (let yes, let p, let bytes) = f.prepare()?
    let result = f.decide(p)?
    match mode
    | "lost" => result as _CoordCommit
    | "rename" =>
      h.assert_eq[String](
        "checkpoint / storage / rename pending failed", result as String)
    else
      h.assert_eq[String](
        "checkpoint / storage / directory sync failed", result as String)
    end
    h.assert_eq[U64](0, f.c.saved())
    f.c.stop("lost peer")
    f.l.worker.stop("lost peer")
    (yes.receipt, p.digest, bytes)

  fun _restart(h: pt.TestHelper, index: USize, mode: String) ? =>
    let f = _TestConnectorRun(h, index where fault = mode)?
    (let receipt, let digest, let bytes) =
      try _interrupt(f, mode)?
      else error
      then f.dispose()?
      end
    let decided = mode != "rename"
    _TestEpoch.file(h, f.roots.l, "pair.prepared", bytes)?
    _TestPairVisible(f.l, 0)?
    let roots =
      _TestPairRoots.reopen(
        h,
        f.roots,
        if decided then receipt end,
        if decided then digest end)
    let next = _TestConnectorRun(h, index, 9 where old = roots)?
    try
      _TestEpoch.file(h, roots.l, "pair.prepared", None)?
      _TestEpoch.file(h, roots.l, "pair.current", if decided then bytes end)?
      if decided then
        _TestPairVisible(next.l, 5)?
        h.assert_eq[U64](5, next.c.saved())
        next.input("/x")?
        h.assert_eq[U64](1, next.l.sequence)
        let two = next.barrier(2)?
        h.assert_array_eq[U8](receipt.digest, two.previous)
        next.drain()?
        _TestPairVisible(next.l, 6)?
      else
        _TestPairVisible(next.l, 0)?
        h.assert_eq[U64](0, next.c.saved())
        next.first()?
        let retry = next.barrier(1)?
        h.assert_eq[U64](9, retry.epoch)
        next.drain()?
        _TestPairVisible(next.l, 5, 9)?
      end
    else error
    then next.dispose()?
    end
