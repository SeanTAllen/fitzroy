use files = "files"

primitive \nodoc\ _LedgerHelper
  fun run(env: Env, root: files.FilePath, mode: String) ? =>
    let f = _ReceiverFixture
    let dir = f.path(root, "data")?
    if mode.at("receiver-serve-") or mode.at("receiver-peer-") then
      _TestServeHelper(env, dir, mode.substring(9))?
      return
    end
    if mode.at("receiver-live-check-") then
      _LiveRestart(root, dir, mode.substring(20))?.verify()?
      env.out.print("committed")
      return
    elseif mode.at("receiver-live-") then
      _LiveRestart(root, dir, mode.substring(14))?.crash()?
      error
    elseif mode.at("receiver-resolve-") then
      _ResolutionRestart(root, dir, mode.substring(17))?.crash()?
      error
    elseif mode.at("receiver-repeat-") then
      _ResolutionRestart(root, dir, mode.substring(16))?.repeat_crash()?
      error
    elseif mode.at("receiver-confirmed-") then
      _ResolutionRestart(root, dir, mode.substring(19))?.verify()?
      env.out.print("resolved")
      return
    elseif mode.at("receiver-writer-") then
      _WriterRestart.crash(root, dir, mode.substring(16))?
      error
    elseif mode.at("receiver-reopen-") then
      _WriterRestart.verify(env, root, dir, mode.substring(16))?
      return
    end
    if mode == "receiver-verify" then
      let restart = _FixedClusterGen(f.other())
      let id = _LedgerStorage.init(dir, restart) as _Bytes
      let loaded = _LedgerStorage.load(dir, id) as _LockedLedger
      loaded.dispose()
      let fresh = loaded.manifest as _UnboundLedger
      env.out.print(String.from_array(fresh.receiver))
      return
    end
    let retry = mode == "receiver-retry"
    let gen = if retry then _FixedClusterGen(f.other()) else f.gen() end
    let point = if retry then "remove" else mode.substring(9) end
    let kill = _KillLedger(root, point)
    _LedgerStorage.init(dir, gen, kill) as _Bytes
    error

class \nodoc\ _KillLedger is _LedgerOps
  let _root: files.FilePath
  let _point: String

  new create(root: files.FilePath, point: String) =>
    _root = root
    _point = point

  fun ref fail_unlock(): Bool => false
  fun ref fail(point: String): Bool => false

  fun ref after(point: String) =>
    if point != _point then return end
    // SIGKILL alone cannot tell the parent which step completed.
    try
      let mark = _ReceiverFixture.path(_root, "at-" + point)?
      if mark.exists() or (not mark.mkdir()) then error end
    else
      ifdef posix then @raise(I32(15)) end
    end
    ifdef posix then @raise(I32(9)) end

primitive \nodoc\ _WriterRestart
  fun _promoted(point: String): Bool =>
    (point == "prepared-header") or (point == "prepared-close")

  fun _file(point: String): String =>
    if _promoted(point) then "committed.2" else "attempt.9.2" end

  fun crash(root: files.FilePath, dir: files.FilePath, point: String) ? =>
    _WriterFixture.seed(dir, _promoted(point))?
    _evidence(root, dir, point, true)?
    let hook = _KillLedger(root, point)
    let opener = _OpenLedger(dir, _ReceiverFixture.id(), hook)
    _WriterFixture.drive(opener)?.dispose()

  fun verify(
    env: Env,
    root: files.FilePath,
    dir: files.FilePath,
    point: String)
    ?
  =>
    _evidence(root, dir, point, false)?
    let binding = _SegmentFixture.binding()?
    let owner = _WriterFixture.drive(_OpenLedger(dir, binding.receiver))?
    owner.dispose()
    let s = owner.manifest as _LedgerState
    if (not binding.matches(s.binding)) or (s.fence != 100) then error end
    (let head, let pending) = receipts(binding)?
    if not head.matches(s.head as _LedgerReceipt) then error end
    if not pending.matches((s.next as _LedgerPrepared).receipt) then error end
    _evidence(root, dir, point, false)?
    match \exhaustive\ owner.location
    | _AtAttempt => env.out.print("attempt.9.2")
    | _Promoted => env.out.print("committed.2")
    | None => error
    end

  fun receipts(binding: _LedgerBinding): (_LedgerReceipt, _LedgerReceipt) ? =>
    let first = _Segment.sealer(binding, 2, None, 100) as _SegmentSealer
    first.add(1, 1, 1, ["seen"]) as None
    let head = first.finish(3) as _LedgerReceipt
    let second = _Segment.sealer(binding, 9, head, 100) as _SegmentSealer
    second.add(1, 4, 1, [""]) as None
    second.add(2, 4, 2, ["held"]) as None
    let pending = second.finish(7) as _LedgerReceipt
    (head, pending)

  fun _evidence(
    root: files.FilePath,
    dir: files.FilePath,
    point: String,
    save: Bool)
    ?
  =>
    let f = _ReceiverFixture
    for name in ["receiver"; "committed.1"; _file(point)].values() do
      let bytes = _ReadAllBytes(f.path(dir, name)?)?
      let copy = f.path(root, "saved-" + name)?
      if save then _CoordApp.write_raw(copy, bytes)?
      elseif not _DigestBytes.equal(bytes, _ReadAllBytes(copy)?) then error
      end
    end
