use files = "files"

use @fdopendir[Pointer[None]](fd: I32) if posix
use @"fdopendir$INODE64"[Pointer[None]](fd: I32) if osx and x86 and lp64
use @ponyint_unix_readdir[Pointer[U8] iso^](dir: Pointer[None] tag) if posix
use @closedir[I32](dir: Pointer[None] tag) if posix

type _StoreNames is (_LedgerNames | _OutputNames | _PairNames)

class val _PairNames
  let role: _CoordRole

  new val create(role': _CoordRole) => role = role'

  fun marker(): String =>
    match \exhaustive\ role
    | _CoordConnectorRole => "pair.connector.init"
    | _CoordListenerRole => "pair.listener.init"
    end

  fun lock(): String => "pair.lock"
  fun temp(): String => "pair.tmp"
  fun manifest(): String => "pair.epoch"
  fun pending(): String => _PairMarkers.pending()

  fun destination(): String =>
    match \exhaustive\ role
    | _CoordConnectorRole => _PairMarkers.current()
    | _CoordListenerRole => _PairMarkers.prepared()
    end

  fun temp_limit(): USize => epoch_size()
  fun epoch_size(): USize => _EpochFile.size()
  fun prefix(): String => "checkpoint / storage / "
  fun sync_error(): String => "checkpoint / storage / file sync failed"
  fun document(): String => "pair epoch"

primitive _PairMarkers
  fun apply(): Array[String] val =>
    let c = _PairNames(_CoordConnectorRole)
    let l = _PairNames(_CoordListenerRole)
    [ c.marker(); l.marker(); c.lock(); c.temp(); c.manifest()
      current(); pending(); prepared() ]

  fun current(): String => "pair.current"
  fun pending(): String => "pair.pending"
  fun prepared(): String => "pair.prepared"

primitive _OutputNames
  fun marker(): String => "output.init"
  fun lock(): String => "output.lock"
  fun temp(): String => "output.tmp"
  fun manifest(): String => "output.epoch"
  fun current(): String => "output.current"
  fun pending(): String => "output.pending"
  fun destination(): String => current()
  fun temp_limit(): USize => epoch_size()
  fun epoch_size(): USize => _WorkerEpochFile.size()
  fun prefix(): String => "checkpoint / storage / "
  fun sync_error(): String => "checkpoint / storage / file sync failed"
  fun document(): String => "output epoch"

  fun markers(): Array[String] val =>
    [marker(); lock(); temp(); manifest(); current(); pending()]

primitive _LedgerNames
  fun temp_limit(): USize => _LedgerManifestFile.unbound_size()
  fun prefix(): String => "receiver / storage / "
  fun sync_error(): String => "receiver / storage / file sync failed"
  fun document(): String => "manifest"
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

class val _WorkerImages
  let current: Bool
  let pending: Bool

  new val create(current': Bool, pending': Bool) =>
    current = current'
    pending = pending'

class val _PairImages
  let current: Bool
  let pending: Bool
  let prepared: Bool

  new val create(current': Bool, pending': Bool, prepared': Bool) =>
    current = current'
    pending = pending'
    prepared = prepared'

type _StoreStage is (_ProvisionStage | _WorkerImages | _PairImages)

primitive _DirectoryScan
  fun open(fd: _OwnedFD box, io: _LedgerIO): Pointer[None] ? =>
    ifdef posix then
      if io.fail("list") then error end
      let flags =
        @ponyint_o_rdonly() or @ponyint_o_directory() or @ponyint_o_cloexec()
      var raw: I32 = -1
      repeat
        raw = @openat(fd.fd(), ".".cstring(), flags)
      until (raw >= 0) or (not _StorageUtil.is_eintr()) end
      if raw < 0 then error end
      // Match the DIR layout that the runtime uses for readdir.
      let handle =
        ifdef osx and x86 and lp64 then @"fdopendir$INODE64"(raw)
        else @fdopendir(raw)
        end
      if handle.is_null() then
        @close(raw)
        error
      end
      handle
    else error
    end

  fun next(handle: Pointer[None], io: _LedgerIO): (String | None) ? =>
    ifdef posix then
      if io.fail("entry") then error end
      @pony_os_clear_errno()
      let p: Pointer[U8] iso = @ponyint_unix_readdir(handle)
      if p.is_null() then
        if @pony_os_errno() != 0 then error end
        return None
      end
      recover val String.from_cstring(consume p) end
    else error
    end

  fun close(handle: Pointer[None], io: _LedgerIO): Bool =>
    ifdef posix then
      (@closedir(handle) == 0) and (not io.fail("list-close"))
    else false
    end

// A partial listing must never authorize initialization or reservation.
class _StoreInventory
  let names: _StoreNames
  let _provision: Bool

  new create(names': _StoreNames, provision: Bool) =>
    names = names'
    _provision = provision

  fun apply(dir: files.Directory box, fd: _OwnedFD box, io: _LedgerIO)
    : (_StoreStage | String)
  =>
    ifdef posix then
      let handle = try _DirectoryScan.open(fd, io)? else return _error() end
      let stage = _scan(dir, handle, io)
      if not _DirectoryScan.close(handle, io) then return _error() end
      stage
    else
      names.prefix() + "unsupported platform"
    end

  fun _scan(dir: files.Directory box, handle: Pointer[None], io: _LedgerIO)
    : (_StoreStage | String)
  =>
    ifdef posix then
      var marker = false
      var lock = false
      var temp = false
      var manifest = false
      var current = false
      var pending = false
      var prepared = false
      let pair =
        (not _provision) and (names isnt _LedgerNames) and
          (names isnt _OutputNames)
      let worker = (names is _OutputNames) and (not _provision)
      repeat
        let name =
          try
            match _DirectoryScan.next(handle, io)?
            | let entry: String => entry
            else break
            end
          else return _error()
          end
        match name
        | names.marker() if not marker => marker = true
        | names.lock() if not lock => lock = true
        | names.temp() if not temp => temp = true
        | names.manifest() if not manifest => manifest = true
        | _OutputNames.current() if worker and not current => current = true
        | _OutputNames.pending() if worker and not pending => pending = true
        | _PairMarkers.current() if pair and not current => current = true
        | _PairMarkers.pending() if pair and not pending => pending = true
        | _PairMarkers.prepared() if pair and not prepared => prepared = true
        else return _invalid()
        end
        match _StorageUtil.stat_at(dir, name)
        | let info: files.FileInfo =>
          if not _StorageUtil.is_regular(info) then return _invalid() end
          if (name == names.marker()) and (info.size != 0) then
            return _invalid()
          end
          if (name == names.temp()) and (info.size > names.temp_limit()) then
            return _invalid()
          end
        else return _error()
        end
      until false end
      if not _provision then
        // Recovery removes pending before it creates the epoch temp.
        if marker or (not lock) or (not manifest) or (temp and pending) then
          return _invalid()
        end
        if worker then return _WorkerImages(current, pending) end
        match names
        | let p: _PairNames =>
          if prepared and (pending or (p.role is _CoordConnectorRole)) then
            return _invalid()
          end
          return _PairImages(current, pending, prepared)
        else return _invalid()
        end
      end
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

  fun _error(): String => names.prefix() + "directory read failed"
  fun _invalid(): String => names.prefix() + "incompatible directory"

type _LedgerDirectory is _StoreDirectory[_LedgerNames]
type _OutputDirectory is _StoreDirectory[_OutputNames]
type _PairDirectory is _StoreDirectory[_PairNames]

// Acquisition and disposal stay with one owner, including on a failed open.
class _StoreDirectory[N: _StoreNames]
  let names: N
  let dir: files.Directory
  let fd: _OwnedFD
  let io: _LedgerIO
  var _lock: (_OwnedFD | None) = None

  new _create(names': N, dir': files.Directory, fd': _OwnedFD, io': _LedgerIO)
  =>
    names = names'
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
    if names is _LedgerNames then
      match _foreign(_PairMarkers())
      | let err: String => return err
      end
      match _foreign(_OutputNames.markers())
      | let err: String => return err
      end
      match _foreign(
        [ "lock"; "current"; "pending"; "epoch"; "epoch.pending"; "prepared"
          "archive.id" ])
      | let err: String => return err
      end
    end
    match \exhaustive\ _StorageUtil.stat_at(dir, names.lock())
    | let info: files.FileInfo =>
      if (not _StorageUtil.is_regular(info)) or (info.size != 0) then
        return _invalid()
      end
      true
    | _StatMissing => false
    | _StatError => names.prefix() + "stat failed"
    end

  fun _foreign(files': Array[String] val): (String | None) =>
    for name in files'.values() do
      match \exhaustive\ _StorageUtil.stat_at(dir, name)
      | _StatMissing => None
      | _StatError => return names.prefix() + "stat failed"
      | let _: files.FileInfo => return _invalid()
      end
    end
    None

  fun _invalid(): String => names.prefix() + "incompatible directory"

  fun ref check_snapshot(): (String | None) =>
    match \exhaustive\ _has_lock()
    | let err: String => return err
    | false => return names.prefix() + "missing lock"
    | true => None
    end
    match _stage(false)
    | let err: String => err
    end

  fun ref _claim(provision: Bool): (_StoreStage | _StoreLocked | String) =>
    match \exhaustive\ _has_lock()
    | let err: String => return err
    | true =>
      match _existing_lock()
      | let failure: (String | _StoreLocked) => return failure
      end
    | false =>
      if not provision then return names.prefix() + "missing lock" end
    end
    let stage =
      match \exhaustive\ _stage(provision)
      | let s: _StoreStage => s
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
      return names.prefix() + "directory unlock failed"
    end
    stage

  fun ref _stage(provision: Bool): (_StoreStage | String) =>
    if provision or (names isnt _LedgerNames) then
      return _StoreInventory(names, provision)(dir, fd, io)
    end
    match \exhaustive\ _StorageUtil.stat_at(dir, names.marker())
    | _StatMissing => None
    | _StatError => return names.prefix() + "stat failed"
    | let _: files.FileInfo =>
      return names.prefix() + "incomplete initialization"
    end
    match \exhaustive\ _StorageUtil.stat_at(dir, names.temp())
    | _StatMissing => None
    | _StatError => return names.prefix() + "stat failed"
    | let info: files.FileInfo =>
      if not _StorageUtil.is_regular(info) then
        return _invalid()
      end
    end
    _ExistingLedger

  fun ref _create_marker(): (String | None) =>
    if io.fail("marker") then return names.prefix() + "marker failed" end
    match \exhaustive\
      _StorageUtil.open_private_create(dir, fd, names.marker())
    | let _: String => names.prefix() + "marker failed"
    | let marker: _OwnedFD =>
      if (not marker.close_checked()) or io.fail("marker-close") then
        return names.prefix() + "marker close failed"
      end
      io.after("marker")
      None
    end

  fun ref _new_lock(): (String | _StoreLocked | None) =>
    if io.fail("create-lock") then return _lock_error() end
    let file =
      match \exhaustive\
        _StorageUtil.open_private_create(dir, fd, names.lock())
      | let _: String => return _lock_error()
      | let f: _OwnedFD => f
      end
    _lock = file
    if names isnt _LedgerNames then io.after("created-lock") end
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
    match \exhaustive\ _FileLocks.open_existing(dir, fd, names.lock())
    | _StoreLocked => _StoreLocked
    | let _: String => _lock_error()
    | let file: _OwnedFD =>
      _lock = file
      io.after("lock")
      None
    end

  fun _lock_error(): String => names.prefix() + "lock failed"
