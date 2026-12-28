use pt = "pony_test"

primitive \nodoc\ _PairFixture
  fun epoch(
    spec: _CommittedCoordSpec,
    value: U64 = 7,
    cluster: _Bytes = _TestWorkerFixture.id(),
    floor: (U64 | None) = None)
    : _EpochRecord
  =>
    let minimum: U64 =
      match floor
      | let n: U64 => n
      else
        if spec.role is _CoordConnectorRole then value else 0 end
      end
    _EpochRecord(spec.role, cluster, value, minimum, spec.spec_digest)

  fun start(
    app: CommittedApplication,
    index: USize,
    inputs: Array[String] val,
    epoch': U64 = 7)
    : _PairSample ?
  =>
    let left = _PairContract(app, _CoordConnectorRole, index)?
    let right = _PairContract(app, _CoordListenerRole, index)?
    let source: _Driver = left.bind_fresh(epoch') as _Driver iso^
    let dest: _Driver = right.bind_fresh(epoch') as _Driver iso^
    let pair = _CutRun.bound(source, dest)
    for text in inputs.values() do pair.run(text)? as None end
    _PairSample(left, right, pair, epoch')?

  fun counters(index: USize = 3): _PairSample ? =>
    start(_PairCounters(4), index, ["a"; "b"; "a"])?

class \nodoc\ _PairSample
  let left: _CommittedCoordSpec
  let right: _CommittedCoordSpec
  let source: _Driver
  let dest: _Driver
  let left_pause: _DriverPause
  let right_pause: _DriverPause
  let sender: _EpochRecord
  let receiver: _EpochRecord
  let request: _CoordPrepare
  let confirmed: _WorkerDecision
  let previous: (_ImageMeta | None)
  let receipt: _LedgerReceipt
  let vote: _OutputPrepared

  new create(
    left': _CommittedCoordSpec,
    right': _CommittedCoordSpec,
    run: _CutRun,
    epoch: U64,
    prior: (_LedgerReceipt | None) = None,
    previous': (_ImageMeta | None) = None)
    ?
  =>
    left = left'
    right = right'
    source = run.source
    dest = run.listener as _Driver
    left_pause = source.pause() as _DriverPause
    right_pause = dest.pause() as _DriverPause
    sender = _PairFixture.epoch(left, epoch)
    receiver = _PairFixture.epoch(right, epoch)
    previous = previous'
    let binding = right.binding(receiver.cluster_id)?
    (let cp, let base, let digest) =
      match \exhaustive\ prior
      | let r: _LedgerReceipt => (r.cp_id + 1, r.position, r.digest)
      | None => (U64(1), U64(0), _LedgerFixture.bytes(0))
      end
    confirmed =
      match \exhaustive\ prior
      | let head: _LedgerReceipt =>
        _WorkerDecision.checkpoint(binding, epoch, head)
      | None => _WorkerDecision.genesis(binding, epoch)
      end
    let position = source.completed()
    request = _CoordPrepare(epoch, cp, position)
    receipt =
      _LedgerReceipt(
        binding,
        epoch,
        cp,
        base,
        digest,
        position,
        run.records.size().u64(),
        _LedgerFixture.bytes(cp.u8()))
    vote = _TestCommittedFixture.prepared(confirmed, receipt)

  fun ref prepare(
    out: _CaptureImage,
    entries: USize = 1,
    bytes: USize = 1)
    : (_Snapshot | String)
  =>
    _PairImage.prepare(
      right,
      receiver,
      confirmed,
      request,
      vote,
      dest,
      right_pause,
      out,
      entries,
      bytes)

  fun ref decide(
    out: _CaptureImage,
    digest: _Bytes,
    entries: USize = 1,
    bytes: USize = 1)
    : (_Snapshot | String)
  =>
    let ack = _CoordPrepared(request.epoch, request.cp_id, digest)
    _PairImage.decide(
      left,
      sender,
      previous,
      request,
      ack,
      source,
      left_pause,
      out,
      entries,
      bytes)

  fun ref save(h: pt.TestHelper): _SavedPair ? =>
    let listener = _CaptureImage
    let first = prepare(listener) as _Snapshot
    h.assert_true(first.digest() is None)
    _FinishSnap(h, first)?
    let digest = first.digest() as _Bytes
    h.assert_array_eq[U8](
      listener.data().trim(listener.bytes.size() - 32), digest)
    let connector = _CaptureImage
    let next = decide(connector, digest) as _Snapshot
    _FinishSnap(h, next)?
    h.assert_array_eq[U8](
      connector.data().trim(connector.bytes.size() - 32),
      next.digest() as _Bytes)
    h.assert_true(source.is_paused(left_pause))
    h.assert_true(dest.is_paused(right_pause))
    _SavedPair(connector.data(), listener.data(), digest)

class \nodoc\ val _SavedPair
  let connector: _Bytes
  let listener: _Bytes
  let digest: _Bytes

  new val create(left: _Bytes, right: _Bytes, digest': _Bytes) =>
    connector = left
    listener = right
    digest = digest'

  fun resume(h: pt.TestHelper, sample: _PairSample): (_CutRun, _ImageMeta) ? =>
    let active = sample.sender.epoch + 1
    let job =
      _PairImage.restore_connector(
        sample.left, sample.sender, active, _ReadImage(connector, 1), 1, 1)
        as _PairConnectorRestore
    (let source, let decision) = _FinishPairRestore.connector(job)?
    h.assert_eq[U64](active, decision.active_epoch)
    h.assert_array_eq[U8](sample.sender.cluster_id, decision.cluster_id)
    let meta = decision.meta
    h.assert_eq[U64](sample.request.position, meta.position)
    h.assert_eq[U64](sample.request.cp_id, meta.cp_id)
    h.assert_eq[U64](sample.request.epoch, meta.commit_epoch)
    h.assert_array_eq[U8](digest, meta.peer_digest)
    let reading =
      _PairImage.restore_listener(
        sample.right,
        sample.receiver,
        active,
        decision,
        _ReadImage(listener, 1),
        1,
        1) as _CommittedRestore
    (let dest, let receipt) = _FinishPairRestore.listener(reading)?
    h.assert_true(sample.receipt.matches(receipt))
    h.assert_eq[U64](0, dest.completed())
    h.assert_eq[U64](meta.position, source.completed())
    h.assert_eq[U64](meta.position, dest.original_frame())
    for driver in [source; dest].values() do
      let state = driver._checkpoint_binding() as _CheckpointBinding box
      h.assert_eq[U64](active, (state.epoch as _CommittedCoordEpoch).value)
      h.assert_eq[String](
        "checkpoint / read / driver sealed",
        driver._load_slot(0, "k", []) as String)
    end
    (_CutRun.bound(source, dest), meta)

primitive \nodoc\ _FinishPairRestore
  fun connector(job: _PairConnectorRestore): (_Driver, _PairDecision) ? =>
    var turns: USize = 0
    while turns < 32 do
      turns = turns + 1
      match \exhaustive\ job.step()
      | (let source: _Driver iso, let decision: _PairDecision) =>
        return (consume source, decision)
      | _StepProgress => None
      | let _: String => error
      end
    end
    error

  fun listener(job: _CommittedRestore): (_Driver, _LedgerReceipt) ? =>
    var turns: USize = 0
    while turns < 32 do
      turns = turns + 1
      match \exhaustive\ job.step()
      | (let dest: _Driver iso, let receipt: _LedgerReceipt) =>
        return (consume dest, receipt)
      | _StepProgress => None
      | let _: String => error
      end
    end
    error
