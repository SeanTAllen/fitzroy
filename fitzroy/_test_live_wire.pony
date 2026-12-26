use pt = "pony_test"

primitive \nodoc\ _LiveFixture
  fun data(): _Bytes =>
    [ 0; 0; 0; 16; 0x98; 1; 38; 3; 2; 4; 6; 7
      0xc6; 0; 0; 0; 3; 97; 0; 255 ]

  fun credit(): _Bytes => [0; 0; 0; 6; 0x95; 1; 39; 3; 2; 4]

  fun proof(kind: U8): _Bytes =>
    _Join(
      [ [as U8: 0; 0; 0; 79; 0x95; 1; kind; 3; 2]
        _GreetingFixture.second() ])

  fun drain(kind: U8): _Bytes =>
    _Join([[as U8: 0; 0; 0; 78; 0x94; 1; kind; 3]; _GreetingFixture.second()])

  fun rejected(code: U8): _Bytes => [0; 0; 0; 5; 0x94; 1; 37; 3; code]

  fun key(h: _SnapCheck, expected: _LedgerRequest, actual: _LedgerRequest) =>
    h.assert_true(expected.binding is actual.binding)
    h.assert_eq[U64](expected.session, actual.session)
    h.assert_eq[U64](expected.cp_id, actual.cp_id)

  fun check(h: pt.TestHelper, b: _LedgerBinding, raw: _Bytes, r: _LedgerReceipt)
  =>
    h.assert_true(r.binding is b)
    _LedgerFixture.check(h, _LedgerFixture.second(b, 3), r)
    _GreetingFixture.detached(h, raw, r)

class \nodoc\ iso _TestLiveWire is pt.UnitTest
  fun name(): String => "ledger/wire/live/fixtures"

  fun apply(h: pt.TestHelper) ? =>
    let b = _SegmentFixture.binding()?
    let conn = _ReceiverWire(b, 3)?
    let wire = _LiveWire(conn)
    let key = _LedgerRequest(b, 3, 2)
    let r = _LedgerFixture.second(b, 3)
    let s = _RestoreLedger(b, 3, r, None) as _LedgerState
    let f = _LiveFixture
    let data = wire.data(key, 4, 6, 7, ["a"; ""; [as U8: 0; 255]])?
    h.assert_array_eq[U8](f.data(), _Join(data))
    let d = wire.request(f.data().trim(4))? as _ReceiverData
    f.key(h, key, d.request)
    h.assert_eq[U64](4, d.sequence)
    h.assert_eq[U64](6, d.frame)
    h.assert_eq[U64](7, d.ordinal)
    h.assert_array_eq[U8]([97; 0; 255], d.body)
    h.assert_array_eq[U8](f.credit(), _Join(wire.credit(key, 4)?))
    let credit = wire.reply(f.credit().trim(4))? as _ReceiverCredit
    f.key(h, key, credit.request)
    h.assert_eq[U64](4, credit.sequence)

    let prepare' = f.proof(40)
    let prepare = wire.prepare(key, r)?
    h.assert_array_eq[U8](prepare', _Join(prepare))
    let m40 = wire.request(prepare'.trim(4))? as _ReceiverPrepare
    f.key(h, key, m40.request)
    f.check(h, b, prepare', m40.receipt)

    let yes' = f.proof(41)
    let yes = wire.yes(key, r)?
    h.assert_array_eq[U8](yes', _Join(yes))
    let m41 = wire.reply(yes'.trim(4))? as _ReceiverYes
    f.key(h, key, m41.request)
    f.check(h, b, yes', m41.receipt)

    let commit' = f.proof(42)
    let commit = wire.commit(_LiveCommit(key, r))?
    h.assert_array_eq[U8](commit', _Join(commit))
    let m42 = wire.request(commit'.trim(4))? as _LiveCommit
    f.key(h, key, m42.request)
    f.check(h, b, commit', m42.receipt)

    let committed' = f.proof(43)
    let committed = wire.committed(key, r)?
    h.assert_array_eq[U8](committed', _Join(committed))
    let m43 = wire.reply(committed'.trim(4))? as _ReceiverCommitted
    f.key(h, key, m43.request)
    f.check(h, b, committed', m43.receipt)

    let finish' = f.drain(44)
    let finish = wire.finish(s)?
    h.assert_array_eq[U8](finish', _Join(finish))
    let m44 = wire.request(finish'.trim(4))? as _ReceiverEnd
    f.check(h, b, finish', m44.head as _LedgerReceipt)

    let drained' = f.drain(45)
    let drained = wire.drained(s)?
    h.assert_array_eq[U8](drained', _Join(drained))
    let m45 = wire.reply(drained'.trim(4))? as _ReceiverDrained
    f.check(h, b, drained', m45.head as _LedgerReceipt)

    let confirm' = f.drain(46)
    let confirm = wire.confirm(s)?
    h.assert_array_eq[U8](confirm', _Join(confirm))
    let m46 = wire.request(confirm'.trim(4))? as _ReceiverConfirm
    f.check(h, b, confirm', m46.head as _LedgerReceipt)

    let reasons: Array[_ReceiverReason] val =
      [ _LedgerMismatch; _LedgerStale; _LedgerConflict; _ReceiverStorageFailure
        _LedgerExhausted; _LedgerInvalid; _LedgerDiverged ]
    for (i, reason) in reasons.pairs() do
      let frame = f.rejected((i + 1).u8())
      h.assert_array_eq[U8](frame, _Join(wire.reject(reason)))
      let e = wire.reply(frame.trim(4))? as _ReceiverReject
      h.assert_is[_ReceiverReason](reason, e.reason)
    end
