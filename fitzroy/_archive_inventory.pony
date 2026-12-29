use files = "files"

primitive _ArchiveInventory
  fun latest(dir: files.Directory box, fd: _OwnedFD box, io: _LedgerIO)
    : (_Generation | None) ?
  =>
    let history = _ArchiveHistory
    let handle = _DirectoryScan.open(fd, io)?
    var marked = false
    try
      while true do
        let leaf =
          match _DirectoryScan.next(handle, io)?
          | let entry: String => entry
          else break
          end
        let info = _StorageUtil.stat_at(dir, leaf) as files.FileInfo
        if leaf == "archive.id" then
          if marked or (not _StorageUtil.is_regular(info)) or (info.size != 0)
          then
            error
          end
          marked = true
        else
          if info.symlink or (not info.directory) then error end
          if not _ArchiveLeaf.valid(leaf) then
            history.add(_Generation.parse(leaf)?)?
          end
        end
      end
    else
      _DirectoryScan.close(handle, io)
      error
    end
    if (not _DirectoryScan.close(handle, io)) or (not marked) then error end
    history.latest()

  fun prepare(path: files.FilePath, io: _LedgerIO): (String | None) =>
    (let dir, let fd) =
      match \exhaustive\ _StorageUtil.open_directory(path)
      | (let d: files.Directory, let f: _OwnedFD) => (d, f)
      | let err: String => return err
      end
    let result = _prepare(dir, fd, io)
    dir.dispose()
    if (not fd.close_checked()) or io.fail("dir-close") then
      return "archive / directory close failed"
    end
    result

  fun _prepare(dir: files.Directory box, fd: _OwnedFD box, io: _LedgerIO)
    : (String | None)
  =>
    if not _layout(dir, fd, io) then
      return "archive / invalid image directory"
    end
    for name in ["lock"; "current"].values() do
      let file =
        match \exhaustive\ _StorageUtil.open_regular_readonly(dir, fd, name)
        | let opened: _OwnedFD => opened
        | let reason: String => return reason
        end
      let sync =
        _StorageUtil.sync_fd(file, dir.path.caps, "archive / sync failed")
      if (not file.close_checked()) or io.fail(name + "-close") then
        return "archive / file close failed"
      end
      if (sync isnt None) or io.fail(name + "-sync") then
        return "archive / file sync failed"
      end
    end
    if io.fail("dir-sync") then return "archive / directory sync failed" end
    _StorageUtil.sync_directory(fd, dir.path.caps)

  fun _layout(dir: files.Directory box, fd: _OwnedFD box, io: _LedgerIO)
    : Bool
  =>
    let handle = try _DirectoryScan.open(fd, io)? else return false end
    var lock = false
    var current = false
    try
      while true do
        match _DirectoryScan.next(handle, io)?
        | None => break
        | "lock" if not lock =>
          let info = _StorageUtil.stat_at(dir, "lock") as files.FileInfo
          if info.size != 0 then error end
          lock = true
        | "current" if not current => current = true
        else error
        end
      end
    else
      _DirectoryScan.close(handle, io)
      return false
    end
    _DirectoryScan.close(handle, io) and lock and current
