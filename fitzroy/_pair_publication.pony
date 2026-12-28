// Keep one checkpoint outstanding through receiver and peer confirmation.
// The caller owns the locks and pauses. On failure, abort any active job
// before releasing the locks and recover under a new epoch.
primitive _PairPublication
  // The owner checks the vote against the exact outstanding output turn.
  fun prepare(
    d: _PairDirectory,
    spec: _CommittedCoordSpec,
    installed: _EpochRecord,
    confirmed: _WorkerDecision,
    request: _CoordPrepare,
    vote: _OutputPrepared,
    driver: _Driver,
    pause: _DriverPause,
    max_entries: USize = 64,
    max_bytes: USize = 262_144)
    : (_PreparingPair | String)
  =>
    if d.names.role isnt _CoordListenerRole then
      return _PairStorage._role_error()
    end
    // A pending file alongside a preparation would prevent recovery.
    if (d.fd.fd() < 0) or
      (_StorageUtil.stat_at(d.dir, _PairMarkers.prepared()) isnt _StatMissing)
    then
      return "checkpoint / storage / expected no listener preparation"
    end
    let writer = _PairWriter(d, "prepare-")
    let result =
      _PairImage.prepare(
        spec,
        installed,
        confirmed,
        request,
        vote,
        driver,
        pause,
        writer,
        max_entries,
        max_bytes)
    match \exhaustive\ writer.begin(result)
    | let err: String => err
    | let job: _WritingPair =>
      _PreparingPair._create(job, d, request, vote, driver, pause)
    end

  // PREPARED omits the position. Keep the original outstanding request.
  fun decide(
    d: _PairDirectory,
    spec: _CommittedCoordSpec,
    installed: _EpochRecord,
    previous: (_ImageMeta | None),
    request: _CoordPrepare,
    prepared: _CoordPrepared,
    driver: _Driver,
    pause: _DriverPause,
    max_entries: USize = 64,
    max_bytes: USize = 262_144)
    : (_DecidingPair | String)
  =>
    if d.names.role isnt _CoordConnectorRole then
      return _PairStorage._role_error()
    end
    let writer = _PairWriter(d, "decide-")
    let result =
      _PairImage.decide(
        spec,
        installed,
        previous,
        request,
        prepared,
        driver,
        pause,
        writer,
        max_entries,
        max_bytes)
    match \exhaustive\ writer.begin(result)
    | let err: String => err
    | let job: _WritingPair =>
      let meta =
        _ImageMeta(
          request.cp_id, request.position, request.epoch, prepared.digest)
      _DecidingPair._create(job, meta)
    end

class _DecidingPair
  let _job: _WritingPair
  let _meta: _ImageMeta

  new _create(job: _WritingPair, meta: _ImageMeta) =>
    _job = job
    _meta = meta

  fun ref abort(): (String | None) => _job.abort()

  fun ref step(): (_StepProgress | _DecidedPair | String) =>
    match \exhaustive\ _job.step()
    | let status: (_StepProgress | String) => status
    | let _: _Bytes => _DecidedPair._create(_meta)
    end

class val _DecidedPair
  let meta: _ImageMeta
  let message: _CoordCommit

  new val _create(meta': _ImageMeta) =>
    meta = meta'
    message = _CoordCommit(meta.commit_epoch, meta.cp_id)
