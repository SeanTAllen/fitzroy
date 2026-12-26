use pt = "pony_test"

class \nodoc\ iso _TestReceiverRecovery is pt.UnitTest
  fun name(): String => "ledger/wire/recovery"

  fun apply(h: pt.TestHelper) ? =>
    let b = _SegmentFixture.binding()?
    let empty = _WirePair(b, 1)?
    let fresh = empty.report(h, None, None, 0)?
    h.assert_true(empty.action(fresh, None)? is _LedgerReady)
    empty.ready(h, fresh)?
    let max = U64.max_value()
    let sum = _LedgerFixture.bytes(7)
    let end' = _LedgerReceipt(b, max - 1, max, max - 1, sum, max, 0, sum)
    let final' = _WirePair(b, max)?
    let last = final'.report(h, end', None, 0)?
    h.assert_true(final'.action(last, end')? is _LedgerReady)
    final'.ready(h, last)?
    let gen =
      recover val
        let width =
          pt.Generators.one_of[U64](
            [2; 127; 128; 255; 256; 65_535; 65_536; 0x1_0000_0000; max - 2])
        let count =
          pt.Generators.frequency[U64](
            [ (3, pt.Generators.u64(0, 1024))
              (1, pt.Generators.unit[U64](max / 28)) ])
        pt.Generators.zip3[U64, U64, U64](width, width, count)
      end
    h.for_all[(U64, U64, U64)](gen)(
      {(data, check)(b) =>
        (let cp, let epoch, let count) = data
        try _WireHistory(check, b, cp, epoch, count)?
        else check.fail("recovery exchange failed")
        end
      })?

class \nodoc\ val _WirePair
  embed _worker: _ReceiverWire
  embed _receiver: _ReceiverWire

  new val create(binding: _LedgerBinding, session: U64) ? =>
    _worker = _ReceiverWire(binding, session)?
    _receiver = _ReceiverWire.open(_Join(_worker.hello()?).trim(4))?

  fun report(
    h: _SnapCheck,
    head: (_LedgerReceipt | None),
    next: _LedgerNext,
    quota: U64)
    : _LedgerState ?
  =>
    let b = _receiver.binding
    let session = _receiver.session
    let state = _RestoreLedger(b, session, head, next) as _LedgerState
    let body = _Join(_receiver.state(state, quota)?).trim(4)
    let reply = _worker.reply(body)? as _ReceiverState
    h.assert_eq[U64](quota, reply.quota)
    _CheckManifest.check(h, b, session, head, next, reply.state)?
    h.assert_true(reply.state.binding is _worker.binding)
    match reply.state.head
    | let r: _LedgerReceipt => h.assert_true(r.binding is _worker.binding)
    end
    match reply.state.next
    | let p: _LedgerPrepared =>
      h.assert_true(p.receipt.binding is _worker.binding)
    | let a: _LedgerAborted =>
      h.assert_true(a.receipt.binding is _worker.binding)
    end
    state

  fun action(state: _LedgerState, choice: (_LedgerReceipt | None))
    : (_LedgerAction | _LedgerError) ?
  =>
    let b = _worker.binding
    let session = _worker.session
    let proof =
      match \exhaustive\ choice
      | None => _WorkerDecision.genesis(b, session)
      | let r: _LedgerReceipt => _WorkerDecision.checkpoint(b, session, r)
      end
    let body = _Join(_worker.resolve(proof)?).trim(4)
    let read = _receiver.decision(body)?
    _LedgerRecovery(state, read.binding, read.session, read.receipt)

  fun ready(h: _SnapCheck, state: _LedgerState) ? =>
    let body = _Join(_receiver.ready(state)?).trim(4)
    let answer = _worker.reply(body)? as _ReceiverReady
    match \exhaustive\ state.head
    | None => h.assert_true(answer.head is None)
    | let r: _LedgerReceipt =>
      let head = answer.head as _LedgerReceipt
      _LedgerFixture.check(h, r, head)
      h.assert_true(head.binding is _worker.binding)
    end

primitive \nodoc\ _WireHistory
  fun apply(
    h: pt.PropertyHelper,
    b: _LedgerBinding,
    cp: U64,
    epoch: U64,
    count: U64)
    ?
  =>
    let first = _LedgerFixture.first(b, epoch)
    _check(h, None, first)?
    let base = cp -? 1
    let previous = _LedgerFixture.bytes(8)
    let digest = _LedgerFixture.bytes(9)
    let original = if (count and 1) == 1 then epoch else epoch -? 1 end
    let head = _LedgerReceipt(b, original, cp, base, previous, cp, 0, digest)
    let next =
      _LedgerReceipt(b, epoch, cp +? 1, cp, digest, cp +? 1, count, previous)
    _check(h, head, next)?

  fun _check(
    h: pt.PropertyHelper,
    head: (_LedgerReceipt | None),
    next: _LedgerReceipt)
    ?
  =>
    let session = next.epoch +? 1
    let pair = _WirePair(next.binding, session)?
    let plain = pair.report(h, head, None, next.count)?
    h.assert_true(pair.action(plain, head)? is _LedgerReady)
    h.assert_true(pair.action(plain, next)? is _LedgerDiverged)
    pair.ready(h, plain)?

    let pending = pair.report(h, head, _LedgerPrepared(next), 0)?
    let changed =
      if next.count == (U64.max_value() / 28) then next.count -? 1
      else next.count +? 1
      end
    let other =
      _LedgerReceipt(
        next.binding,
        next.epoch,
        next.cp_id,
        next.base,
        next.previous,
        next.position,
        changed,
        next.digest)
    h.assert_true(pair.action(pending, other)? is _LedgerDiverged)

    let commit = pair.action(pending, next)? as _LedgerCommit
    _LedgerFixture.check(h, next, commit.receipt)
    let committed = pending.commit(session, commit.receipt) as _LedgerState
    pair.ready(h, committed)?
    let resume = _WirePair(next.binding, session +? 1)?
    let saved = resume.report(h, committed.head, committed.next, 0)?
    h.assert_true(resume.action(saved, next)? is _LedgerReady)

    let abort = pair.action(pending, head)? as _LedgerAbort
    _LedgerFixture.check(h, next, abort.receipt)
    let aborted = pending.abort(session, abort.receipt) as _LedgerState
    pair.ready(h, aborted)?
    let retry = _WirePair(next.binding, session +? 1)?
    let after = retry.report(h, aborted.head, aborted.next, 0)?
    let evidence = after.next as _LedgerAborted
    _LedgerFixture.check(h, next, evidence.receipt)
    h.assert_true(retry.action(after, head)? is _LedgerReady)
    h.assert_true(retry.action(after, next)? is _LedgerDiverged)
    retry.ready(h, after)?
