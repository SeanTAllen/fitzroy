use pt = "pony_test"

class \nodoc\ iso _TestListenerProof is pt.UnitTest
  fun name(): String => "committed/coord/listener/proof"

  fun apply(h: pt.TestHelper) =>
    for mode in
      [ "prior"; "vote"; "quota"; "binding"; "fence"; "head"; "receipt"
        "next"; "commit-epoch"; "commit-id"; "before-ack"; "copy" ].values()
    do
      try
        let f = _TestListenerRun(h)?
        try _proof(f, mode)?
        else error
        then f.dispose()?
        end
      else h.fail("listener proof failed at " + mode)
      end
    end

  fun _proof(f: _TestListenerRun, mode: String) ? =>
    f.first()?
    let w = f.worker
    match mode
    | "prior" | "vote" =>
      let v = f.vote(1, 5)?
      let p = v.prior
      let wrong =
        if mode == "prior" then
          let copy = _OutputReady(p.state, p.quota, p.startup)
          _OutputPrepared(copy, v.receipt)
        else
          _OutputPrepared(p, _LedgerFixture.first(p.state.binding, 8))
        end
      w.output(_OutputTurn(wrong)) as String
      _TestEpoch.file(f.h, f.disk, "pair.pending", None)?
    | "commit-id" | "commit-epoch" =>
      f.write()?
      let bytes = f.prepared()?
      let cmd =
        if mode == "commit-id" then _CoordCommit(8, 2)
        else _CoordCommit(7, 1)
        end
      w.commit(cmd) as String
      _TestEpoch.file(f.h, f.disk, "pair.prepared", bytes)?
      _TestEpoch.file(f.h, f.disk, "pair.current", None)?
    | "before-ack" =>
      f.publish()?
      w.prepare(_CoordPrepare(8, 2, 6)) as String
    else
      let ack = f.publish()?
      let a = ack.ready
      let s = a.state
      let copy = _LedgerFixture.copy(ack.receipt)?
      let other =
        _LedgerReceipt(
          s.binding,
          8,
          1,
          copy.base,
          copy.previous,
          copy.position,
          copy.count,
          _LedgerFixture.bytes(3))
      let owner =
        if mode == "binding" then _SegmentFixture.binding()? else s.binding end
      let fence: U64 = if mode == "fence" then 9 else 8 end
      let head = if mode == "head" then other else copy end
      let pending = if mode == "next" then _LedgerPrepared(other) end
      let state = _LedgerState._create(owner, fence, head, pending)
      let quota = if mode == "quota" then a.quota + 1 else a.quota end
      let receipt = if mode == "receipt" then other else copy end
      let event = _OutputCommitted(_OutputReady(state, quota), receipt)
      let action = w.output(_OutputTurn(event))
      if mode == "copy" then
        action as _CoordCommitted
        return
      end
      action as String
    end
    w.output(f.turn) as String
    w.commit(_CoordCommit(8, 1)) as String
    w.step() as String
