use files = "files"

class \nodoc\ _TestPublicationFiles
  var stage: String = "crash markers"

  fun ref apply(
    root: files.FilePath,
    worker: files.FilePath,
    ledger: files.FilePath,
    round: U64,
    replies: Bool,
    spec: _CommittedSpec,
    binding: _LedgerBinding)
    ?
  =>
    if replies then
      _markers(root, round, "at-head-publish", "at-worker-confirmed")?
    else
      _markers(root, round, "at-publish-close", "at-publish-confirm")?
    end
    stage = "worker epoch"
    let f = _TestWorkerFixture
    let data = _ReadAllBytes(f.file(worker)?)?
    let epoch = _WorkerEpochFile.decode(spec, data) as _WorkerEpoch
    if (epoch.epoch != round) or
      (not _DigestBytes.equal(epoch.lineage, f.id()))
    then
      error
    end

    stage = "expected receipts"
    let first = _Segment.sealer(binding, 1, None, 4096) as _SegmentSealer
    first.add(1, 1, 1, ["a=1"]) as None
    first.add(2, 2, 1, ["b=1"]) as None
    let seed = first.finish(2) as _LedgerReceipt
    let records: Array[_Bytes] val =
      ["b=2".array(); "a=2".array(); "a=3".array()]
    // Recovery preserves the epoch 2 receipt for frames 3 and 4.
    let vote = _Live.seal(binding, round.min(2), seed, 3, 4, records)?
    let head =
      if replies and (round == 2) then vote
      elseif round < 3 then seed
      else
        let empty = _Live.seal(binding, 3, vote, 6, 6, [])?
        _Live.seal(binding, 3, empty, 7, 7, ["b=3".array(); "a=4".array()])?
      end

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
    stage = "prepared receipt"
    if (not replies) and (round < 3) then
      let prepared = state.next as _LedgerPrepared
      if not prepared.receipt.matches(vote) then error end
    elseif state.next isnt None then error
    end

    let decision = if round == 2 then vote else head end
    _image(worker, "output.current", spec, epoch, decision)?
    if (not replies) and (round == 1) then
      _image(worker, "output.pending", spec, epoch, vote)?
    else
      stage = "output.pending removal"
      _missing(worker, "output.pending")?
    end

  fun _markers(
    root: files.FilePath,
    round: U64,
    first: String,
    second: String)
    ?
  =>
    let a = files.FilePath.from(root, first, root.caps)?
    if not files.FileInfo(a)?.directory then error end
    if round == 1 then
      _missing(root, second)?
    else
      let b = files.FilePath.from(root, second, root.caps)?
      if not files.FileInfo(b)?.directory then error end
    end

  fun _missing(path: files.FilePath, name: String) ? =>
    let dir = files.Directory(path)?
    let info = _StorageUtil.stat_at(dir, name)
    dir.dispose()
    if info isnt _StatMissing then error end

  fun ref _image(
    worker: files.FilePath,
    name: String,
    spec: _CommittedSpec,
    epoch: _WorkerEpoch,
    expected: _LedgerReceipt)
    ?
  =>
    // Opening the worker here would remove pending and advance the epoch.
    stage = name + " restore"
    let path = _TestWorkerFixture.file(worker, name)?
    let bytes = _ReadImage(_ReadAllBytes(path)?)
    let read = _CommittedImage.restore(spec, epoch, bytes) as _CommittedRestore
    var steps: USize = 0
    while steps < 64 do
      steps = steps + 1
      match \exhaustive\ read.step()
      | _StepProgress => None
      | let _: String => error
      | (let d: _Driver iso, let receipt: _LedgerReceipt) =>
        stage = name + " receipt and position"
        if (not receipt.matches(expected)) or
          (d.completed() != expected.position)
        then
          error
        end
        stage = name + " saved counts"
        _probe(consume d, expected.position)?
        return
      end
    end
    error

  fun _probe(driver: _Driver, position: U64) ? =>
    (let b, let a) =
      match position
      | 2 => ("b=2", "a=2")
      | 4 => ("b=3", "a=4")
      | 7 => ("b=4", "a=5")
      else error
      end
    driver.start("b a".array()) as None
    for text in [b; a].values() do
      if not driver.pending() then error end
      let chunks = driver.resume() as Array[ByteSeq] val
      if (String.from_array(_Join(chunks)) != text) or
        (not driver.written())
      then
        error
      end
    end
    if not driver.pending() then error end
    driver.resume() as None
    if (not driver.idle()) or (driver.completed() != (position + 1)) then
      error
    end
