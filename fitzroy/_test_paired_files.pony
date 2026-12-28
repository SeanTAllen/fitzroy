use files = "files"

class \nodoc\ _TestPairedFiles
  var stage: String = "crash markers"

  fun ref apply(
    root: files.FilePath,
    ledger: files.FilePath,
    round: U64,
    binding: _LedgerBinding,
    c: _CommittedCoordSpec,
    l: _CommittedCoordSpec)
    ?
  =>
    let f = _ReceiverFixture
    for (i, point) in
      ["head-publish"; "prepare-confirm"; "decide-confirm"].pairs()
    do
      let name: String = "at-" + point
      if i.u64() < round then
        if not files.FileInfo(f.path(root, name)?)?.directory then error end
      else _TestPublicationFiles._missing(root, name)?
      end
    end

    stage = "expected receipts"
    let first = _Segment.sealer(binding, 1, None, 4096) as _SegmentSealer
    first.add(1, 1, 1, ["a=1"]) as None
    first.add(2, 2, 1, ["b=1"]) as None
    let seed = first.finish(2) as _LedgerReceipt
    // The second and third attempts produce identical rows in different epochs.
    let rows: Array[_Bytes] val = ["b=2".array(); "a=2".array(); "a=3".array()]
    let vote = _Live.seal(binding, round.min(3), seed, 3, 4, rows)?
    let head =
      if round < 4 then seed
      else
        let empty = _Live.seal(binding, 4, vote, 6, 6, [])?
        _Live.seal(binding, 4, empty, 7, 7, ["b=3".array(); "a=4".array()])?
      end
    let prepared = (round == 2) or (round == 3)

    stage = "receiver manifest"
    let lock = _LedgerStorage.load(ledger, binding.receiver) as _LockedLedger
    let manifest = lock.manifest
    lock.dispose()
    let state = manifest as _LedgerState
    if (state.fence != round) or (not state.binding.matches(binding)) or
      (not _SameHead(state.head, head))
    then
      error
    end
    if prepared then
      if not (state.next as _LedgerPrepared).receipt.matches(vote) then
        error
      end
    elseif state.next isnt None then error
    end

    stage = "listener images"
    let right = _TestLiveProcess._open(f.path(root, "listener")?, l)?
    right.dispose()
    _epoch(right, round)?
    let current = right.current as _PairProof
    if not (current.header as _LedgerReceipt).matches(head) then error end
    if prepared then
      let pending = right.prepared as _PairProof
      if not (pending.header as _LedgerReceipt).matches(vote) then error end
    elseif right.prepared isnt None then error
    end

    stage = "connector decision"
    let left = _TestLiveProcess._open(f.path(root, "connector")?, c)?
    left.dispose()
    _epoch(left, round)?
    if left.prepared isnt None then error end
    let meta = (left.current as _PairProof).header as _ImageMeta
    let peer = if round == 3 then right.prepared as _PairProof else current end
    let decision = peer.header as _LedgerReceipt
    if (meta.cp_id != decision.cp_id) or (meta.position != decision.position) or
      (meta.commit_epoch != decision.epoch) or
      (not _DigestBytes.equal(meta.peer_digest, peer.digest))
    then
      error
    end

    if round >= 4 then
      stage = "saved counts"
      _probe(root, left, right, head, round + 1)?
    end

  // Restore into disposable drivers so the real restart can remain empty.
  fun _probe(
    root: files.FilePath,
    left: _VerifiedPairStore,
    right: _VerifiedPairStore,
    expected: _LedgerReceipt,
    active: U64)
    ?
  =>
    let f = _TestWorkerFixture
    let a = f.file(f.file(root, "connector")?, _PairMarkers.current())?
    let b = f.file(f.file(root, "listener")?, _PairMarkers.current())?
    let job =
      _PairImage.restore_connector(
        left.spec,
        left.epoch as _EpochRecord,
        active,
        _ReadImage(_ReadAllBytes(a)?)) as _PairConnectorRestore
    (let src, let decision) = _FinishPairRestore.connector(job)?
    let load =
      _PairImage.restore_listener(
        right.spec,
        right.epoch as _EpochRecord,
        active,
        decision,
        _ReadImage(_ReadAllBytes(b)?)) as _CommittedRestore
    (let dst, let receipt) = _FinishPairRestore.listener(load)?
    if not receipt.matches(expected) then error end
    let run = _CutRun.bound(src, dst)
    run.run("b a")? as None
    if run.records.size() != 2 then error end
    (let first, let b_count) = run.records(0)?
    (let second, let a_count) = run.records(1)?
    if (first != 8) or (second != 8) or (b_count != "b=4") or
      (a_count != "a=5")
    then
      error
    end

  fun _epoch(store: _VerifiedPairStore, round: U64) ? =>
    if store.pending or ((store.epoch as _EpochRecord).epoch != round) then
      error
    end
