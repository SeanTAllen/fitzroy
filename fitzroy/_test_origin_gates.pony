use pt = "pony_test"

class \nodoc\ iso _TestOriginGates is pt.UnitTest
  fun name(): String => "committed/coord/origin/gates"

  fun apply(h: pt.TestHelper) ? =>
    _retry(h, false)?
    _retry(h, true)?
    for mode in ["summary"; "ready"; "reply"].values() do
      let f = _TestOrigin(h)?
      try _reject(f, mode)?
      else error
      then f.dispose()
      end
    end

  fun _retry(h: pt.TestHelper, fail_close: Bool) ? =>
    let f = _TestOrigin(h)?
    try
      f.connect()?
      f.finish()?
      f.s.mode = "refuse"
      f.receive()?
      h.assert_eq[USize](0, f.s.sent.size())
      h.assert_eq[USize](0, f.s.closes)
      f.held()
      f.s.mode = "inline"
      f.s.close_now = not fail_close
      f.owner.writable()
      h.assert_eq[USize](1, f.s.sent.size())
      h.assert_eq[USize](1, f.s.closes)
      if fail_close then
        f.held()
        f.owner.fail("close failed")
        f.owner.closed()
        h.assert_eq[String]("close failed", f.result()? as String)
      else h.assert_eq[U64](0, f.result()? as U64)
      end
      f.send()?
      h.assert_eq[U64](0, f.d.result()? as U64)
    else error
    then f.dispose()
    end

  fun _reject(f: _TestOrigin, mode: String) ? =>
    let h = f.h
    let s = f.s
    s.close_now = false
    let wrong: _ToConnector =
      match mode
      | "summary" =>
        f.owner.start()
        f.d.owner.start()
        let m = f.d.s.reply()? as _PairSummary
        _PairSummary("other", m.cluster, m.epoch, false, None, None)
      | "ready" =>
        f.propose()?
        let r = f.d.s.reply()? as _PairReady
        _PairReady(_PairProposal("other", r.accepted.recover_msg))
      else
        f.propose()?
        f.authorize()?
        let r = f.d.s.reply()? as _PairReconciled
        _PairReconciled(_PairProposal("other", r.proposal.recover_msg))
      end
    s.mode = "delay"
    f.inject(wrong)?
    h.assert_eq[USize](0, s.opens)
    let reject = f.request()? as _CoordReject
    let reason =
      match mode
      | "summary" => "peer / job mismatch"
      | "ready" => "checkpoint / adoption mismatch"
      else "checkpoint / reconciliation mismatch"
      end
    h.assert_eq[String](reason, reject.reason)
    if mode == "summary" then
      (f.roots.c.run()? as _VerifiedPairStore).dispose()
      _TestEpoch.disk(h, f.roots.c, 7, 7, false)?
    else f.held()
    end
    h.assert_eq[USize](0, s.closes)
    f.owner.sent_id(s.id)
    h.assert_eq[USize](1, s.closes)
    if mode != "summary" then f.held() end
    f.owner.closed()
    h.assert_eq[String](reason, f.result()? as String)

class \nodoc\ iso _TestOriginGrant is pt.UnitTest
  fun name(): String => "committed/coord/origin/grant"

  fun apply(h: pt.TestHelper) ? =>
    for mode in ["record"; "checkpoint"; "settle"; "unsaved"].values() do
      let f = _TestOrigin(h)?
      try _check(f, mode)?
      else error
      then f.dispose()
      end
    end

  fun _check(f: _TestOrigin, mode: String) ? =>
    let h = f.h
    let s = f.s
    f.connect()?
    f.owner.record(s, s.current()?, "/z".array())
    h.assert_eq[USize](0, s.sent.size())
    f.input("/x")?
    h.assert_eq[String]("", f.d.records(0)?._2)
    let prior = s.current()?
    f.owner.checkpoint(s, prior)
    if mode != "unsaved" then f.checkpoint()? end
    match mode
    | "record" =>
      f.owner.record(h, prior, "/z".array())
      h.assert_eq[USize](0, s.sent.size())
      f.input("/x")?
      h.assert_eq[String]("\x00x=2", f.d.records(1)?._2)
      f.checkpoint()?
      f.drain()?
    | "checkpoint" =>
      f.owner.checkpoint(h, prior)
      f.owner.settled(s, prior)
      h.assert_eq[USize](0, s.sent.size())
      f.drain()?
    else
      f.owner.settled(h, prior)
      f.request()? as _CoordReject
      h.assert_eq[USize](0, s.cancelled)
      h.assert_eq[String](
        "input / unexpected settlement", f.result()? as String)
    end
