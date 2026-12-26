use files = "files"

use @fdopendir[Pointer[None]](fd: I32) if posix
use @"fdopendir$INODE64"[Pointer[None]](fd: I32) if osx and x86 and lp64
use @ponyint_unix_readdir[Pointer[U8] iso^](dir: Pointer[None] tag) if posix
use @closedir[I32](dir: Pointer[None] tag) if posix

primitive _LedgerNames
  fun marker(): String => "receiver.init"
  fun lock(): String => "receiver.lock"
  fun temp(): String => "receiver.tmp"
  fun manifest(): String => "receiver"

  fun committed(cp: U64): String => "committed." + cp.string()

  fun attempt(epoch: U64, cp: U64): String =>
    "attempt." + epoch.string() + "." + cp.string()

  fun markers(): Array[String] val => [marker(); lock(); temp(); manifest()]

primitive _StartLedger
primitive _ResumeLedger
primitive _PublishLedger
primitive _FinishLedger
primitive _ExistingLedger

type _ProvisionStage is
  ( _StartLedger
  | _ResumeLedger
  | _PublishLedger
  | _FinishLedger
  | _ExistingLedger )

// Only explicit initialization scans a directory. An error after a valid
// prefix must never turn a partial listing into permission to initialize.
primitive _LedgerInventory
  fun apply(dir: files.Directory box, fd: _OwnedFD box, io: _LedgerIO)
    : (_ProvisionStage | String)
  =>
    ifdef posix then
      if io.fail("list") then return _error() end
      let flags =
        @ponyint_o_rdonly() or @ponyint_o_directory() or @ponyint_o_cloexec()
      var raw: I32 = -1
      repeat
        raw = @openat(fd.fd(), ".".cstring(), flags)
      until (raw >= 0) or (not _StorageUtil.is_eintr()) end
      if raw < 0 then return _error() end
      // Match the DIR layout that the runtime uses for readdir.
      let handle =
        ifdef osx and x86 and lp64 then @"fdopendir$INODE64"(raw)
        else @fdopendir(raw)
        end
      if handle.is_null() then
        @close(raw)
        return _error()
      end
      let stage = _scan(dir, handle, io)
      if (@closedir(handle) != 0) or io.fail("list-close") then
        return _error()
      end
      stage
    else
      "receiver / storage / unsupported platform"
    end

  fun _scan(dir: files.Directory box, handle: Pointer[None], io: _LedgerIO)
    : (_ProvisionStage | String)
  =>
    ifdef posix then
      let names = _LedgerNames
      var marker = false
      var lock = false
      var temp = false
      var manifest = false
      repeat
        let failed = io.fail("entry")
        @pony_os_clear_errno()
        let p: Pointer[U8] iso =
          if failed then recover iso Pointer[U8] end
          else @ponyint_unix_readdir(handle)
          end
        if p.is_null() then
          let err = if failed then I32(1) else @pony_os_errno() end
          if err != 0 then return _error() end
          break
        end
        let name = recover val String.from_cstring(consume p) end
        match name
        | names.marker() if not marker => marker = true
        | names.lock() if not lock => lock = true
        | names.temp() if not temp => temp = true
        | names.manifest() if not manifest => manifest = true
        else return _invalid()
        end
        match _StorageUtil.stat_at(dir, name)
        | let info: files.FileInfo =>
          if not _StorageUtil.is_regular(info) then return _invalid() end
          if (name == names.marker()) and (info.size != 0) then
            return _invalid()
          end
          if (name == names.temp()) and
            (info.size > _LedgerManifestFile.unbound_size())
          then
            return _invalid()
          end
        else return _error()
        end
      until false end
      match (marker, lock, temp, manifest)
      | (false, false, false, false) => _StartLedger
      | (true, false, false, false) => _ResumeLedger
      | (true, true, _, false) => _PublishLedger
      | (true, true, false, true) => _FinishLedger
      | (false, true, false, true) => _ExistingLedger
      else _invalid()
      end
    else _error()
    end

  fun _error(): String => "receiver / storage / directory read failed"
  fun _invalid(): String => "receiver / storage / incompatible directory"

// Acquisition and disposal stay with one owner, including on a failed open.
class _LedgerDirectory
  let dir: files.Directory
  let fd: _OwnedFD
  let io: _LedgerIO
  var _lock: (_OwnedFD | None) = None

  new _create(dir': files.Directory, fd': _OwnedFD, io': _LedgerIO) =>
    dir = dir'
    fd = fd'
    io = io'

  fun ref dispose() =>
    if fd.fd() < 0 then return end
    dir.dispose()
    fd.dispose()
    match _lock
    | let lock: _OwnedFD => lock.dispose()
    end

  fun _has_lock(): (Bool | String) =>
    let names = _LedgerNames
    for name in
      ["lock"; "current"; "pending"; "epoch"; "epoch.pending"; "prepared"]
        .values()
    do
      match \exhaustive\ _StorageUtil.stat_at(dir, name)
      | _StatMissing => None
      | _StatError => return "receiver / storage / stat failed"
      | let _: files.FileInfo => return _LedgerInventory._invalid()
      end
    end
    match \exhaustive\ _StorageUtil.stat_at(dir, names.lock())
    | let info: files.FileInfo =>
      if (not _StorageUtil.is_regular(info)) or (info.size != 0) then
        return _LedgerInventory._invalid()
      end
      true
    | _StatMissing => false
    | _StatError => "receiver / storage / stat failed"
    end

  fun ref check_snapshot(): (String | None) =>
    match \exhaustive\ _has_lock()
    | let err: String => return err
    | false => return "receiver / storage / missing lock"
    | true => None
    end
    match _stage(false)
    | let err: String => err
    end

  fun ref _claim(provision: Bool): (_ProvisionStage | _StoreLocked | String) =>
    match \exhaustive\ _has_lock()
    | let err: String => return err
    | true =>
      match _existing_lock()
      | let failure: (String | _StoreLocked) => return failure
      end
    | false =>
      if not provision then return "receiver / storage / missing lock" end
    end
    let stage =
      match \exhaustive\ _stage(provision)
      | let s: _ProvisionStage => s
      | let err: String => return err
      end
    if stage is _StartLedger then
      match _create_marker()
      | let err: String => return err
      end
    end
    if (stage is _StartLedger) or (stage is _ResumeLedger) then
      match _new_lock()
      | let err: (String | _StoreLocked) => return err
      end
    end
    if (_lock is None) or (not _FileLocks.release(fd, io)) then
      return "receiver / storage / directory unlock failed"
    end
    stage

  fun ref _stage(provision: Bool): (_ProvisionStage | String) =>
    if provision then return _LedgerInventory(dir, fd, io) end
    match \exhaustive\ _StorageUtil.stat_at(dir, _LedgerNames.marker())
    | _StatMissing => None
    | _StatError => return "receiver / storage / stat failed"
    | let _: files.FileInfo =>
      return "receiver / storage / incomplete initialization"
    end
    match \exhaustive\ _StorageUtil.stat_at(dir, _LedgerNames.temp())
    | _StatMissing => None
    | _StatError => return "receiver / storage / stat failed"
    | let info: files.FileInfo =>
      if not _StorageUtil.is_regular(info) then
        return _LedgerInventory._invalid()
      end
    end
    _ExistingLedger

  fun ref _create_marker(): (String | None) =>
    if io.fail("marker") then return "receiver / storage / marker failed" end
    match \exhaustive\
      _StorageUtil.open_private_create(dir, fd, _LedgerNames.marker())
    | let _: String => "receiver / storage / marker failed"
    | let marker: _OwnedFD =>
      if (not marker.close_checked()) or io.fail("marker-close") then
        return "receiver / storage / marker close failed"
      end
      io.after("marker")
      None
    end

  fun ref _new_lock(): (String | _StoreLocked | None) =>
    if io.fail("create-lock") then return _lock_error() end
    let file =
      match \exhaustive\
        _StorageUtil.open_private_create(dir, fd, _LedgerNames.lock())
      | let _: String => return _lock_error()
      | let f: _OwnedFD => f
      end
    _lock = file
    if io.fail("lock") then return _lock_error() end
    match \exhaustive\ _FileLocks.exclusive(file.fd())
    | _StoreLocked => _StoreLocked
    | let _: String => _lock_error()
    | None =>
      io.after("lock")
      None
    end

  fun ref _existing_lock(): (String | _StoreLocked | None) =>
    if io.fail("lock") then return _lock_error() end
    match \exhaustive\ _FileLocks.receiver(dir, fd)
    | _StoreLocked => _StoreLocked
    | let _: String => _lock_error()
    | let file: _OwnedFD =>
      _lock = file
      io.after("lock")
      None
    end

  fun _lock_error(): String => "receiver / storage / lock failed"
