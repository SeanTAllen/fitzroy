use pt = "pony_test"

class \nodoc\ iso _TestSessionAdmission is pt.UnitTest
  fun name(): String => "ledger/session/admission"

  fun apply(h: pt.TestHelper) ? =>
    let s = _History(_ReceiverFixture.root(h)?)?
    let b = s.binding
    let id = _ReceiverFixture.other()
    let wrong = _LedgerBinding(id, b.lineage, b.stream, b.schema)?
    let unused = _TestSessionFixture(h, s)?
    unused.sink.dispose()
    unused.retired()?
    let malformed = _TestSessionFixture(h, s)?
    malformed.reject(["0000bad"], _LedgerInvalid, true)?
    h.assert_false(malformed.io.tried("fence-create"))
    malformed.retired()?
    _refuse(h, s, 1, wrong, _LedgerMismatch)?
    let absent = _Resolution.open(s.dir)?
    absent.dispose()
    let fresh = absent.manifest as _UnboundLedger
    h.assert_array_eq[U8](b.receiver, fresh.receiver)
    let initial = _TestSessionFixture(h, s)?
    initial.start()?
    initial.drain()?
    for owner in
      [ wrong; _Resolution.other(b)?
        _LedgerBinding(b.receiver, b.lineage, "other", b.schema)?
        _LedgerBinding(b.receiver, b.lineage, b.stream, "other")? ].values()
    do
      _refuse(h, s, 4, owner, _LedgerMismatch)?
    end
    _refuse(h, s, 2, b, _LedgerStale)?
    _refuse(h, s, 3, b, _LedgerStale)?
    _Resolution.check(h, s, 3, 0, None)?
    _decisions(h, s)?

  fun _refuse(
    h: pt.TestHelper,
    s: _History,
    session: U64,
    owner: _LedgerBinding,
    reason: _ReceiverReason)
    ?
  =>
    let c = _TestSessionFixture(h, s, session where binding = owner)?
    c.reject(c.worker.hello()?, reason)?
    h.assert_false(c.io.tried("fence-create"))
    c.retired()?

  fun _decisions(h: pt.TestHelper, s: _History) ? =>
    for e in [as U64: 4; 5; 6; 7; 8].values() do
      let c = _TestSessionFixture(h, s, e)?
      c.hello()?
      let wrong = _ReceiverWire(s.binding, e - 1)?
      let k = _LedgerRequest(s.binding, e, 1)
      let chunks: Array[ByteSeq] val =
        match e
        | 4 => wrong.resolve(_WorkerDecision.genesis(s.binding, e - 1))?
        | 5 => [[as U8: 0; 0; 0; 4; 0x93; 1; 3; 5]]
        | 6 => c.live.data(k, 1, 1, 1, ["x"])?
        | 7 => c.worker.hello()?
        else c.decision(_LedgerFixture.first(s.binding))?
        end
      let reason = if e == 8 then _LedgerDiverged else _LedgerInvalid end
      c.reject(chunks, reason)?
      h.assert_false(c.io.tried("attempt-create"))
      c.retired()?
      _Resolution.check(h, s, e, 0, None)?
    end
