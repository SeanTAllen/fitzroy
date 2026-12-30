use pt = "pony_test"

class \nodoc\ iso _TestOutputLimits is pt.UnitTest
  fun name(): String => "ledger/output/limits"

  fun apply(h: pt.TestHelper) ? =>
    let empty = recover val Array[ByteSeq].init("", 64) end
    let excess = recover val Array[ByteSeq].init("", 65) end
    let m = _LedgerFixture.bytes(7, 524_288)
    let c = _TestOutputFixture(h)?
    let quota: U64 = 1_048_576 + 56
    c.start(None, quota)?
    c.data(1, 1, 1, 1, empty)?
    c.data(1, 2, 2, 1, [m; m])?
    let s = _Segment.sealer(c.b, c.epoch, None, quota) as _SegmentSealer
    s.add(1, 1, 1, []) as None
    s.add(2, 2, 1, [m; m]) as None
    let r = s.finish(2) as _LedgerReceipt
    c.prepare(r)?
    c.commit(r)?
    c.drain(r)?
    _bad(h, 0, excess, 0, _LedgerOrder)?
    _bad(h, 1, excess, 0, _MeasureTooManyBuffers)?
    _bad(h, 1, [m; m; "a"], 0, _MeasureRecordTooLarge)?
    _bad(h, 1, [], 27, _LedgerQuota)?
    _bad(h, 1, [], 0, _LedgerQuota)?
    let full = _TestOutputFixture(h)?
    full.start(None, 59)?
    full.data(1, 1, 2, 1, [])?
    full.data(1, 2, 2, 2, ["abc"])?
    full.worker.dispose()
    let small = _TestOutputFixture(h)?
    small.start(None, 58)?
    small.data(1, 1, 2, 1, [])?
    let problem = small.failed(small.worker.record(2, ["abc"]), "data")?
    h.assert_true(problem.cause is _LedgerQuota)
    h.assert_eq[U64](58, problem.quota as U64)
    h.assert_eq[String](
      "output / data / checkpoint 1 / frame 2 / quota 58 / quota exceeded",
      problem.description())
    let exact = _TestOutputFixture(h)?
    exact.start(None, 28)?
    exact.data(1, 1, 1, 1, [])?
    exact.worker.dispose()
    _order(h)?
    _last(h)?

  fun _bad(
    h: pt.TestHelper,
    frame: U64,
    chunks: Array[ByteSeq] val,
    quota: U64,
    cause: _SegmentError)
    ?
  =>
    let c = _TestOutputFixture(h)?
    c.start(None, quota)?
    let fail = c.failed(c.worker.record(frame, chunks), "data")?
    h.assert_true(fail.cause is cause)
    h.assert_eq[U64](1, fail.checkpoint as U64)
    h.assert_eq[U64](frame, fail.frame as U64)
    h.assert_eq[U64](quota, fail.quota as U64)
    let s = _Segment.sealer(c.b, c.epoch, None, quota) as _SegmentSealer
    h.assert_true(s.record(frame, chunks)._3 is cause)
    h.assert_true(s.record(1, [])._3 is _LedgerClosed)
    h.assert_true(s.add(1, 1, 1, []) is _LedgerClosed)
    h.assert_true(s.finish(1) is _LedgerClosed)

  fun _order(h: pt.TestHelper) ? =>
    let b = _SegmentFixture.binding()?
    let prior = _LedgerFixture.first(b)
    let empty = _TestOutputFixture(h)?
    empty.start(prior, 0)?
    let seal = _Segment.sealer(b, empty.epoch, prior, 0) as _SegmentSealer
    let final = seal.finish(prior.position) as _LedgerReceipt
    empty.prepare(final)?
    h.assert_false(empty.commit(final)?.can_advance())
    empty.drain(final)?
    let fresh = _TestOutputFixture(h)?
    fresh.start()?
    let mismatch = fresh.failed(fresh.worker.finish(1), "end")?
    h.assert_true(mismatch.cause is _LedgerConflict)
    h.assert_true(mismatch.checkpoint is None)
    h.assert_eq[String](
      "output / end / END position or DRAINED head mismatch",
      mismatch.description())
    for written in [true; false].values() do
      for op in ["data"; "prepare"; "end"; "wrong"].values() do
        let c = _TestOutputFixture(h)?
        c.start(prior)?
        if written then c.data(2, 1, 12, 1, ["x"])? end
        let w = c.worker
        match op
        | "data" =>
          let pos: U64 = if written then 11 else 10 end
          let e = c.failed(w.record(pos, []), op)?
          h.assert_true(e.cause is _LedgerOrder)
        | "prepare" =>
          let pos: U64 = if written then 11 else 9 end
          let e = c.failed(w.prepare(2, pos), op)?
          h.assert_true(e.cause is _LedgerOrder)
        | "wrong" =>
          let e = c.failed(w.prepare(3, 12), "prepare")?
          h.assert_true(e.cause is _LedgerConflict)
        | "end" =>
          let pos: U64 = if written then 10 else 12 end
          let err = c.failed(w.finish(pos), op)?
          if written then
            h.assert_true(err.cause is _LedgerInvalid)
            h.assert_eq[U64](2, err.checkpoint as U64)
          else
            h.assert_true(err.cause is _LedgerConflict)
            h.assert_eq[U64](1, err.checkpoint as U64)
          end
        end
      end
    end

  fun _last(h: pt.TestHelper) ? =>
    let max = U64.max_value()
    let b = _SegmentFixture.binding()?
    let at_limit = _LedgerFixture.second(b where pos = max)
    let last_cp = _LedgerFixture.second(b, 2, max, max - 1 where pos = max)
    for op in ["data"; "prepare"; "end"].values() do
      _blocked(h, _TestOutputFixture(h, max)?, None, op)?
      _blocked(h, _TestOutputFixture(h)?, at_limit, op)?
      _blocked(h, _TestOutputFixture(h)?, last_cp, op)?
      for cp in [as U64: 2; max - 1].values() do
        let prior = _LedgerFixture.second(b, 2, cp, max - 2 where pos = max - 1)
        let c = _TestOutputFixture(h)?
        h.assert_true(c.start(prior, 0)?.can_advance())
        let seal = _Segment.sealer(b, c.epoch, prior, 0) as _SegmentSealer
        let proof = seal.finish(max) as _LedgerReceipt
        c.prepare(proof)?
        h.assert_false(c.commit(proof)?.can_advance())
        _try_more(h, c, proof, op)?
      end
    end

  fun _blocked(
    h: pt.TestHelper,
    c: _TestOutputFixture,
    head: (_LedgerReceipt | None),
    op: String)
    ?
  =>
    h.assert_false(c.start(head)?.can_advance())
    _try_more(h, c, head, op)?

  fun _try_more(
    h: pt.TestHelper,
    c: _TestOutputFixture,
    head: (_LedgerReceipt | None),
    op: String)
    ?
  =>
    if op == "end" then
      c.drain(head)?
      return
    end
    let result =
      if op == "data" then c.worker.record(1, [])
      else c.worker.prepare(1, 1)
      end
    let e = c.failed(result, op)?
    h.assert_true(e.cause is _LedgerExhausted)
    let known: U64 =
      match head
      | let r: _LedgerReceipt => try r.cp_id +? 1 else U64.max_value() end
      else 1
      end
    h.assert_eq[U64](known, e.checkpoint as U64)
    let detail =
      match head
      | None => "session exhausted"
      | let r: _LedgerReceipt if r.cp_id == U64.max_value() =>
        "checkpoint exhausted"
      else "input position exhausted"
      end
    h.assert_true(e.description().contains(detail), e.description())
