class _PreparingPair
  let _job: _WritingPair
  let _dir: _PairDirectory
  let _request: _CoordPrepare
  let _vote: _OutputPrepared
  let _driver: _Driver
  let _pause: _DriverPause

  new _create(
    job: _WritingPair,
    d: _PairDirectory,
    request: _CoordPrepare,
    vote: _OutputPrepared,
    driver: _Driver,
    pause: _DriverPause)
  =>
    _job = job
    _dir = d
    _request = request
    _vote = vote
    _driver = driver
    _pause = pause

  fun ref abort(): (String | None) => _job.abort()

  fun ref step(): (_StepProgress | _PreparedPair | String) =>
    match \exhaustive\ _job.step()
    | let status: (_StepProgress | String) => status
    | let digest: _Bytes =>
      let msg = _CoordPrepared(_request.epoch, _request.cp_id, digest)
      _PreparedPair._create(_dir, msg, _vote, _driver, _pause)
    end

class _PreparedPair
  var _dir: (_PairDirectory | None)
  let message: _CoordPrepared
  let _vote: _OutputPrepared
  let _driver: _Driver
  let _pause: _DriverPause

  new _create(
    d: _PairDirectory,
    msg: _CoordPrepared,
    vote: _OutputPrepared,
    driver: _Driver,
    pause: _DriverPause)
  =>
    _dir = d
    message = msg
    _vote = vote
    _driver = driver
    _pause = pause

  fun ref abort() => _dir = None

  // Only the returned vote permits the owner to request receiver commit.
  fun ref promote(commit: _CoordCommit): (_OutputPrepared | String) =>
    let d =
      match _dir = None
      | let dir: _PairDirectory => dir
      else return "checkpoint / write / preparation closed"
      end
    if (message.epoch != commit.epoch) or (message.cp_id != commit.cp_id) then
      return "checkpoint / write / commit mismatch"
    end
    if not _driver.is_paused(_pause) then
      return "checkpoint / write / driver not paused"
    end
    match _PairResolution.promote(d, "promote-rename", "promote-confirm")
    | let err: String => err
    else _vote
    end
