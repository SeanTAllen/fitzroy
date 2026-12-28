use files = "files"

primitive \nodoc\ _TestWorkerHelper
  fun run(env: Env, root: files.FilePath, mode: String) ? =>
    let f = _TestWorkerFixture
    let spec = f.spec()?
    let dir = f.file(root, "data")?
    let store = _CommittedStorage
    if mode.at("live-") then
      _TestLiveProcess(env, root, dir, mode.substring(5))?
      return
    end
    if mode.at("epoch-") then
      _TestEpochProcess(env, root, dir, mode.substring(6))?
      return
    end
    if mode.at("pair-") then
      _TestPairHelper(env, root, dir, mode.substring(5))?
      return
    end
    if mode.at("publish-") then
      _PublishWorkerProcess(env, root, dir, mode.substring(8))?
      return
    end
    if mode.at("recover-") then
      _RecoverWorkerProcess(env, root, dir, mode.substring(8))?
      return
    end
    if mode.at("check-") then
      let point: String = mode.substring(6)
      _remnants(dir, spec, point)?
      let id =
        if point.at("reserve-") then f.id()
        else store.init(dir, spec, _FixedClusterGen(f.other())) as _Bytes
        end
      let w = _TestReserve(dir, spec, id)? as _ReservedWorker
      w.dispose()
      let lineage = w.decision().binding.lineage
      f.verify(dir, f.bytes(spec, lineage, w.decision().session)?)?
      env.out.print(
        String.from_array(lineage) + " " + w.decision().session.string())
      return
    end
    if mode == "repeat-init" then
      _remnants(dir, spec, "init-rename")?
      let again = _FixedClusterGen(f.other())
      store.init(dir, spec, again, _KillLedger(root, "remove")) as _Bytes
    elseif mode == "repeat-reserve" then
      _remnants(dir, spec, "reserve-rename")?
      _kill(dir, spec, _KillLedger(root, "reserve-publish"))?
    elseif mode.at("reserve-") then
      store.init(dir, spec, f.gen()) as _Bytes
      (_TestReserve(dir, spec, f.id())? as _ReservedWorker).dispose()
      f.verify(dir, f.bytes(spec, f.id(), 1)?)?
      _kill(dir, spec, _KillLedger(root, mode))?
    else
      store.init(dir, spec, f.gen(), _KillLedger(root, mode)) as _Bytes
    end
    error

  fun _kill(d: files.FilePath, spec: _CommittedSpec, kill: _KillLedger) ? =>
    let id = _TestWorkerFixture.id()
    (_TestReserve(d, spec, id, kill)? as _ReservedWorker).dispose()

  fun _remnants(d: files.FilePath, spec: _CommittedSpec, point: String) ? =>
    let f = _TestWorkerFixture
    let zero = f.bytes(spec, f.id(), 0)?
    match point
    | "marker" => f.verify(d, [], 1)?
    | "created-lock" | "lock" | "generate" => f.verify(d, [], 3)?
    | "init-create" => f.verify(d, [], 7, [])?
    | "init-write" | "init-sync" | "init-close" => f.verify(d, [], 7, zero)?
    | "init-rename" | "init-publish" => f.verify(d, zero, 11)?
    | "remove" | "confirm" => f.verify(d, zero)?
    | "reserve-create" => f.verify(d, f.bytes(spec, f.id(), 1)?, 14, [])?
    | "reserve-write" | "reserve-sync" | "reserve-close" =>
      let two = f.bytes(spec, f.id(), 2)?
      f.verify(d, f.bytes(spec, f.id(), 1)?, 14, two)?
    | "reserve-rename" | "reserve-publish" =>
      f.verify(d, f.bytes(spec, f.id(), 2)?)?
    | "reserve-twice" => f.verify(d, f.bytes(spec, f.id(), 3)?)?
    else error
    end

primitive \nodoc\ _RecoverWorkerProcess
  fun apply(env: Env, root: files.FilePath, dir: files.FilePath, point: String)
    ?
  =>
    let x = _TestWorkerImage()?
    if point.at("check-") then
      let cut: String = point.substring(6)
      let epoch: U64 =
        if (cut == "rename") or (cut == "publish") then 8 else 7 end
      let mask: USize =
        if (cut == "step") or (cut == "close") then 58 else 26 end
      x.verify(dir, epoch, mask)?
      let opening = x.open(dir) as _OpeningWorker
      (let worker, let steps) = x.finish(opening)?
      if steps != 4 then error end
      let output = x.resume(worker, epoch + 1)?
      worker.dispose()
      x.verify(dir, epoch + 1)?
      env.out.print(output)
      return
    end
    let hook: String =
      if point == "repeat" then
        x.verify(dir, 7)?
        "recover-sync"
      else
        x.seed(dir)?
        if (point == "rename") or (point == "publish") then
          "reserve-" + point
        else "recover-" + point
        end
      end
    let work = x.open(dir, _KillLedger(root, hook)) as _OpeningWorker
    (let unexpected, _) = x.finish(work)?
    unexpected.dispose()
    error

primitive \nodoc\ _PublishWorkerProcess
  fun apply(env: Env, root: files.FilePath, dir: files.FilePath, point: String)
    ?
  =>
    let x = _TestPublication()?
    if point.at("check-") then
      let cut: String = point.substring(6)
      let published = (cut == "rename") or (cut == "confirm")
      let pending: (_Bytes | None) =
        if not published then
          if (cut == "create") or (cut == "step") then [] else x.next end
        end
      x.check(dir, published, pending)?
      env.out.print(x.reopen(dir, published)?)
      return
    end
    let run = x.start(dir, _KillLedger(root, "publish-" + point))?
    run.begin(x.vote where bytes = 1)?
    run.publish()?
    run.worker.dispose()
    error
