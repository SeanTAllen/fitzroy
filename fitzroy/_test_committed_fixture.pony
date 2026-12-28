use buffered = "buffered"
use crypto = "crypto"
use pt = "pony_test"

primitive \nodoc\ _TestCommittedFixture
  fun job(app: Application[Replayable], revision: String = "r1")
    : _CommittedSpec ?
  =>
    let replay = app._checkpoint_spec("Worker", revision) as _CheckpointSpec
    _CommittedSpec(replay, _ReceiverFixture.id(), "binary")?

  fun plain(): _CommittedSpec ? =>
    let src = ReplaySourceConfig[String](_Word, "127.0.0.1", 0, "s1")
    let sink = TCPSinkConfig[String](_Text, "127.0.0.1", 1)
    job(Fitzroy.replay_source[String]("Input", src).to_sink(sink))?

  fun saved(epoch: U64 = 7): _WorkerEpoch ? =>
    _WorkerEpoch(_TestWorkerFixture.id(), epoch)?

  fun prepared(
    decision: _WorkerDecision,
    vote: _LedgerReceipt,
    next: _LedgerNext = None)
    : _OutputPrepared
  =>
    let state =
      _LedgerState._create(
        decision.binding, decision.session, decision.receipt, next)
    _OutputPrepared(_OutputReady(state, 4096), vote)

  fun first(job': _CommittedSpec, position: U64, count: U64)
    : (_WorkerDecision, _OutputPrepared) ?
  =>
    let b = job'.binding(_TestWorkerFixture.id())?
    let d = _WorkerDecision.genesis(b, 7)
    let vote =
      _LedgerReceipt(
        b,
        7,
        1,
        0,
        _LedgerFixture.bytes(0),
        position,
        count,
        _LedgerFixture.bytes(88))
    (d, prepared(d, vote))

  fun checksum(body: _Bytes): _Bytes ? =>
    let digest = crypto.Digest.sha256()? .> append(body)?.final()?
    _Join([body; digest])

  // Build the reference bytes without the image or manifest writer.
  fun image(spec: _CommittedSpec, r: _LedgerReceipt, sections: _Bytes = [])
    : _Bytes ?
  =>
    let w: buffered.Writer = buffered.Writer
    w.write("FZWC\x01")
    w.u32_be(spec.description.size().u32())
    w.write(spec.description)
    w.u64_be(r.position)
    w.u64_be(r.cp_id)
    w.u64_be(r.epoch)
    w.write(r.binding.lineage)
    w.u64_be(r.epoch)
    w.u64_be(r.cp_id)
    w.u64_be(r.base)
    w.write(r.previous)
    w.u64_be(r.position)
    w.u64_be(r.count)
    w.write(r.digest)
    w.write(sections)
    checksum(_Join(w.done()))?

  fun rejected(
    h: pt.TestHelper,
    got: (_Snapshot | _CommittedRestore | _StepDone | _StepProgress | String),
    reason: String,
    context: String,
    loc: SourceLoc = __loc)
  =>
    match \exhaustive\ got
    | let err: String => h.assert_eq[String](reason, err, context, loc)
    | let _: _Snapshot | let _: _CommittedRestore | _StepDone | _StepProgress =>
      h.fail("unexpected success at " + loc.line().string() + " / " + context)
    end

  fun finish(
    h: _SnapCheck,
    reading: _CommittedRestore,
    expected: _LedgerReceipt)
    : (_Driver iso^, USize) ?
  =>
    var steps: USize = 0
    while steps < 256 do
      steps = steps + 1
      match \exhaustive\ reading.step()
      | _StepProgress => None
      | (let d: _Driver iso, let r: _LedgerReceipt) =>
        h.assert_true(r.matches(expected))
        h.assert_eq[U64](expected.position, d.completed())
        h.assert_eq[U64](expected.position, d.records())
        return (consume d, steps)
      | let reason: String => h.fail(reason); error
      end
    end
    h.fail("committed restore did not finish")
    error
