use files = "files"

primitive \nodoc\ _LedgerHelper
  fun run(env: Env, root: files.FilePath, mode: String) ? =>
    let f = _ReceiverFixture
    let dir = f.path(root, "data")?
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
    let kill = _KillInit(root, point)
    _LedgerStorage.init(dir, gen, kill) as _Bytes
    error

class \nodoc\ _KillInit is _LedgerOps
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
