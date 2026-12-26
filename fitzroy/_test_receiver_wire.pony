use pt = "pony_test"

primitive \nodoc\ _GreetingFixture
  fun hello(): _Bytes =>
    _Join(
      [ [as U8: 0; 0; 0; 51; 0x97; 1; 32; 5]
        [as U8: 0xc4; 16]; "receiver-1234567"
        [as U8: 0xc4; 16]; "lineage-ABCDEFGH"
        [as U8: 0xc4; 3; 105; 110; 0; 0xc4; 4]; "done" ])

  fun first(): _Bytes =>
    _Join(
      [ [as U8: 0x97; 2; 1; 0; 0xc4; 32]; "\x00".repeat_str(32)
        [as U8: 10; 2; 0xc4; 32]; "\x03".repeat_str(32) ])

  fun second(): _Bytes =>
    _Join(
      [ [as U8: 0x97; 3; 2; 10; 0xc4; 32]; "\x03".repeat_str(32)
        [as U8: 20; 5; 0xc4; 32]; "\x04".repeat_str(32) ])

  fun state(kind: U8 = 1): _Bytes =>
    _Join(
      [ [as U8: 0; 0; 0; 0x9a; 0x97; 1; 33; 5; 0]
        first(); [as U8: kind]; second() ])

  fun genesis(): _Bytes => [0; 0; 0; 4; 0x93; 1; 34; 5]

  fun checkpoint(): _Bytes =>
    _Join([[as U8: 0; 0; 0; 78; 0x94; 1; 35; 5]; second()])

  fun ready(): _Bytes =>
    _Join([[as U8: 0; 0; 0; 78; 0x94; 1; 36; 5]; first()])

  fun rejected(code: U8): _Bytes => [0; 0; 0; 5; 0x94; 1; 37; 5; code]

  fun frames(): Array[_Bytes] val =>
    [hello(); state(); genesis(); checkpoint(); ready(); rejected(7)]

  fun separate(h: pt.TestHelper, body: _Bytes, field: _Bytes) =>
    let start = body.cpointer().usize()
    let address = field.cpointer().usize()
    h.assert_true((address < start) or (address >= (start + body.size())))

  fun detached(h: pt.TestHelper, body: _Bytes, r: _LedgerReceipt) =>
    separate(h, body, r.previous)
    separate(h, body, r.digest)

class \nodoc\ iso _TestReceiverWire is pt.UnitTest
  fun name(): String => "ledger/wire/fixtures"

  fun apply(h: pt.TestHelper) ? =>
    let f = _GreetingFixture
    let b = _SegmentFixture.binding()?
    let worker = _ReceiverWire(b, 5)?
    let hello = f.hello()
    h.assert_array_eq[U8](hello, _Join(worker.hello()?))
    let receiver = _ReceiverWire.open(hello.trim(4))?
    h.assert_eq[U64](5, receiver.session)
    let bound = receiver.binding
    h.assert_true(b.matches(bound))
    h.assert_true(b isnt bound)
    f.separate(h, hello, bound.receiver)
    f.separate(h, hello, bound.lineage)
    f.separate(h, hello, bound.stream.array())
    f.separate(h, hello, bound.schema.array())

    let fresh = _RestoreLedger(b, 5, None, None) as _LedgerState
    let initial: _Bytes = [0; 0; 0; 8; 0x97; 1; 33; 5; 7; 0xc0; 0; 0xc0]
    let start: _Bytes = [0; 0; 0; 5; 0x94; 1; 36; 5; 0xc0]
    h.assert_array_eq[U8](initial, _Join(receiver.state(fresh, 7)?))
    h.assert_array_eq[U8](start, _Join(receiver.ready(fresh)?))
    let saved' = worker.reply(initial.trim(4))? as _ReceiverState
    h.assert_eq[U64](7, saved'.quota)
    _CheckManifest.check(h, b, 5, None, None, saved'.state)?
    let ready' = worker.reply(start.trim(4))? as _ReceiverReady
    h.assert_true(ready'.head is None)

    let head = _LedgerFixture.first(b, 2)
    let next = _LedgerFixture.second(b, 3)
    let pending = _LedgerPrepared(next)
    let state = _RestoreLedger(b, 5, head, pending) as _LedgerState
    let saved = f.state()
    h.assert_array_eq[U8](saved, _Join(receiver.state(state, 0)?))
    let report = worker.reply(saved.trim(4))? as _ReceiverState
    h.assert_eq[U64](0, report.quota)
    _CheckManifest.check(h, b, 5, head, pending, report.state)?
    f.detached(h, saved, report.state.head as _LedgerReceipt)
    let p = report.state.next as _LedgerPrepared
    f.detached(h, saved, p.receipt)

    let genesis = _WorkerDecision.genesis(b, 5)
    h.assert_array_eq[U8](f.genesis(), _Join(worker.resolve(genesis)?))
    let empty = receiver.decision(f.genesis().trim(4))?
    h.assert_true(empty.binding is bound)
    h.assert_eq[U64](5, empty.session)
    h.assert_true(empty.receipt is None)
    let decision = _WorkerDecision.checkpoint(b, 5, next)
    let checkpoint = f.checkpoint()
    h.assert_array_eq[U8](checkpoint, _Join(worker.resolve(decision)?))
    let proof = receiver.decision(checkpoint.trim(4))?
    h.assert_eq[U64](5, proof.session)
    h.assert_true(proof.binding is bound)
    let r = proof.receipt as _LedgerReceipt
    h.assert_true(r.binding is bound)
    _LedgerFixture.check(h, next, r)
    f.detached(h, checkpoint, r)

    let aborted = state.abort(5, next) as _LedgerState
    h.assert_array_eq[U8](f.state(2), _Join(receiver.state(aborted, 0)?))
    let ready = f.ready()
    h.assert_array_eq[U8](ready, _Join(receiver.ready(aborted)?))
    let answer = worker.reply(ready.trim(4))? as _ReceiverReady
    let actual = answer.head as _LedgerReceipt
    _LedgerFixture.check(h, head, actual)
    f.detached(h, ready, actual)

    let errors: Array[_ReceiverReason] val =
      [ _LedgerMismatch; _LedgerStale; _LedgerConflict; _ReceiverStorageFailure
        _LedgerExhausted; _LedgerInvalid; _LedgerDiverged ]
    for (i, reason) in errors.pairs() do
      let frame = f.rejected((i + 1).u8())
      h.assert_array_eq[U8](frame, _Join(receiver.reject(reason)))
      let denied = worker.reply(frame.trim(4))? as _ReceiverReject
      h.assert_is[_ReceiverReason](reason, denied.reason)
    end
