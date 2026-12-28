use files = "files"

primitive \nodoc\ _TestWorkerHelper
  fun run(env: Env, root: files.FilePath, mode: String) ? =>
    let f = _TestWorkerFixture
    let spec = f.spec()?
    let dir = f.file(root, "data")?
    let store = _CommittedStorage
    if mode.at("check-") then
      let point: String = mode.substring(6)
      _remnants(dir, spec, point)?
      let id =
        if point.at("reserve-") then f.id()
        else store.init(dir, spec, _FixedClusterGen(f.other())) as _Bytes
        end
      let w = store.reserve(dir, spec, id) as _ReservedWorker
      w.dispose()
      let lineage = w.binding.lineage
      f.verify(dir, f.bytes(spec, lineage, w.session)?)?
      env.out.print(String.from_array(lineage) + " " + w.session.string())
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
      (store.reserve(dir, spec, f.id()) as _ReservedWorker).dispose()
      f.verify(dir, f.bytes(spec, f.id(), 1)?)?
      _kill(dir, spec, _KillLedger(root, mode))?
    else
      store.init(dir, spec, f.gen(), _KillLedger(root, mode)) as _Bytes
    end
    error

  fun _kill(d: files.FilePath, spec: _CommittedSpec, kill: _KillLedger) ? =>
    let id = _TestWorkerFixture.id()
    (_CommittedStorage.reserve(d, spec, id, kill) as _ReservedWorker).dispose()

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
