use files = "files"

class _ArchiveScan
  let _dir: files.Directory
  let _handle: Pointer[None]
  let _io: _LedgerIO
  embed _history: _ArchiveHistory = _ArchiveHistory
  var _marked: Bool = false
  var _closed: Bool = false

  new create(dir: files.Directory, handle: Pointer[None], io: _LedgerIO) =>
    _dir = dir
    _handle = handle
    _io = io

  fun ref step(): (_StepProgress | _Generation | None | String) =>
    var left: USize = 64
    while left > 0 do
      let entry =
        try _DirectoryScan.next(_handle, _io)?
        else return _finish("archive / scan failed")
        end
      match \exhaustive\ entry
      | None =>
        if not _marked then return _finish("archive / invalid inventory") end
        return _finish(_history.latest())
      | let leaf: String =>
        match _StorageUtil.stat_at(_dir, leaf)
        | let info: files.FileInfo =>
          try _add(leaf, info)?
          else return _finish("archive / invalid inventory")
          end
        else return _finish("archive / stat failed")
        end
      end
      left = left - 1
    end
    _StepProgress

  fun ref _add(leaf: String, info: files.FileInfo box) ? =>
    if leaf == "archive.id" then
      if _marked or (not _StorageUtil.is_regular(info)) or (info.size != 0)
      then
        error
      end
      _marked = true
    else
      if info.symlink or (not info.directory) then error end
      if not _ArchiveLeaf.valid(leaf) then
        _history.add(_Generation.parse(leaf)?)?
      end
    end

  fun ref _finish(result: (_Generation | None | String))
    : (_Generation | None | String)
  =>
    _closed = true
    _dir.dispose()
    if not _DirectoryScan.close(_handle, _io) then
      return "archive / scan close failed"
    end
    result

  fun _final() =>
    ifdef posix then
      if not _closed then @closedir(_handle) end
    end

primitive _ArchiveSync
  fun apply(
    fd: _OwnedFD box,
    caps: files.FileCaps box,
    io: _LedgerIO,
    point: String)
    : Bool
  =>
    if io.fail(point) then return false end
    if _StorageUtil.sync_fd(fd, caps, "archive / sync failed") isnt None then
      return false
    end
    io.after(point)
    true

primitive _ArchiveInventory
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
    match _layout(dir, fd, io)
    | let err: String => return err
    end
    for name in ["lock"; "current"].values() do
      let file =
        match \exhaustive\ _StorageUtil.open_regular_readonly(dir, fd, name)
        | let opened: _OwnedFD => opened
        | let reason: String => return reason
        end
      let sync = _ArchiveSync(file, dir.path.caps, io, name + "-sync")
      if (not file.close_checked()) or io.fail(name + "-close") then
        return "archive / file close failed"
      end
      if not sync then
        return "archive / file sync failed"
      end
    end
    if not _ArchiveSync(fd, dir.path.caps, io, "dir-sync") then
      return "archive / directory sync failed"
    end

  fun _layout(dir: files.Directory box, fd: _OwnedFD box, io: _LedgerIO)
    : (String | None)
  =>
    let handle =
      try _DirectoryScan.open(fd, io)?
      else return "archive / scan failed"
      end
    let result = _entries(dir, handle, io)
    if not _DirectoryScan.close(handle, io) then
      return "archive / scan close failed"
    end
    result

  fun _entries(dir: files.Directory box, handle: Pointer[None], io: _LedgerIO)
    : (String | None)
  =>
    let invalid = "archive / invalid image directory"
    var lock = false
    var current = false
    while true do
      let entry =
        try _DirectoryScan.next(handle, io)?
        else return "archive / scan failed"
        end
      match entry
      | None => break
      | "lock" if not lock =>
        match _StorageUtil.stat_at(dir, "lock")
        | let info: files.FileInfo =>
          if info.size != 0 then return invalid end
        else return "archive / stat failed"
        end
        lock = true
      | "current" if not current => current = true
      else return invalid
      end
    end
    if (not lock) or (not current) then invalid end
