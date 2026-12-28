use files = "files"

primitive \nodoc\ _TestEpochProcess
  fun apply(env: Env, root: files.FilePath, c: files.FilePath, mode: String) ?
  =>
    let f = _TestWorkerFixture
    let id = f.id()
    let l = f.file(root, "listener")?
    let left = _TestPairFiles(_CoordConnectorRole)?
    let right = _TestPairFiles(_CoordListenerRole)?
    let names: Array[String] val =
      [ "pair.listener.init"; "pair.lock"; "pair.tmp"; "pair.epoch"
        "pair.current"; "pair.pending" ]
    let buf = "torn".array()
    let check = mode.at("check-")
    let twice = mode == "repeat"
    let cut: String = if check then mode.substring(6) else mode end
    let active: U64 =
      if check and (cut == "reserve-rename") then 10
      elseif check or twice then 9
      else 8
      end
    if check or twice then
      let prior = active - 1
      let floor: U64 = if cut == "confirm-rename" then prior else 7 end
      left.verify(c, left.bytes(id, prior, floor)?)?
      if (cut == "reserve-rename") or twice then
        f.verify(l, right.bytes(id, 7)?, 42 where pending = buf, names = names)?
      else
        right.verify(l, right.bytes(id, prior)?)?
      end
    else
      if not l.mkdir() then error end
      left.seed(c, left.bytes(id, 7, 7)?, 10)?
      f.seed(l, right.bytes(id, 7)?, 42 where pending = buf, names = names)?
    end
    let ops =
      if check then None
      elseif twice then _KillLedger(root, "reserve-publish")
      else _KillLedger(root, cut)
      end
    let connector = _open(c, left.spec, ops)?
    let listener = _open(l, right.spec, ops)?
    let summary = listener.summary() as _PairSummary
    let r = connector.reserve(summary) as _ReservedPair
    let adopted = listener.adopt(r.message) as _AdoptedPair
    let confirmed = r.confirm(adopted.ready) as _ConfirmedPair
    confirmed.dispose()
    adopted.dispose()
    if not check then error end
    left.verify(c, left.bytes(id, active, active)?)?
    right.verify(l, right.bytes(id, active)?)?
    env.out.print(active.string())

  fun _open(
    path: files.FilePath,
    spec: _CommittedCoordSpec,
    ops: (_KillLedger | None))
    : _VerifiedPairStore ?
  =>
    let job =
      _PairStorage.open(path, spec, _TestWorkerFixture.id(), ops)
        as _OpeningPair
    job.step() as _VerifiedPairStore
