use files = "files"

use @pony_os_clear_errno[None]()
use @pony_os_errno[I32]()
use @ponyint_o_rdonly[I32]() if posix
use @ponyint_o_rdwr[I32]() if posix
use @ponyint_o_creat[I32]() if posix
use @ponyint_o_directory[I32]() if posix
use @ponyint_o_cloexec[I32]() if posix
use @open[I32](pathname: Pointer[U8] tag, flags: I32, ...) if posix
use @openat[I32](fd: I32, path: Pointer[U8] tag, flags: I32, ...) if posix
use @renameat[I32](
  fd: I32, from: Pointer[U8] tag, tofd: I32, to: Pointer[U8] tag) if posix
use @unlinkat[I32](fd: I32, target: Pointer[U8] tag, flags: I32) if posix
use @read[ISize](fd: I32, buf: Pointer[U8] tag, count: USize) if posix
use @write[ISize](fd: I32, buf: Pointer[U8] tag, count: USize) if posix
use @fsync[I32](fd: I32) if posix
use @flock[I32](fd: I32, operation: I32) if posix
use @fchmod[I32](fd: I32, mode: U32) if posix
use @close[I32](fd: I32) if posix

primitive _StoreLocked
primitive _NoCheckpoint
primitive _StatMissing
primitive _StatError

class _OwnedFD
  var _fd: I32

  new _create(fd': I32) =>
    _fd = fd'

  fun fd(): I32 => _fd

  fun ref close_checked(): Bool =>
    ifdef posix then
      if _fd == -1 then return false end
      let raw = _fd
      _fd = -1
      @close(raw) == 0
    else false
    end

  fun ref dispose() =>
    ifdef posix then
      if _fd != -1 then
        let raw = _fd
        _fd = -1
        @close(raw)
      end
    end

  fun _final() =>
    ifdef posix then
      if _fd != -1 then @close(_fd) end
    end

primitive _StorageUtil
  fun is_regular(info: files.FileInfo box): Bool =>
    info.file and (not info.symlink)

  fun same_inode(a: files.FileInfo box, b: files.FileInfo box): Bool =>
    (a.device == b.device) and (a.inode == b.inode)

  fun is_enoent(): Bool =>
    @pony_os_errno() == 2

  fun is_eintr(): Bool =>
    @pony_os_errno() == 4

  fun private_mode(): U32 =>
    0x180

  fun stat_at(
    dir: files.Directory box,
    name: String)
    : (files.FileInfo | _StatMissing | _StatError)
  =>
    @pony_os_clear_errno()
    try dir.infoat(name)?
    else
      if is_enoent() then _StatMissing else _StatError end
    end

  fun has_caps(caps: files.FileCaps box): Bool =>
    caps(files.FileLookup) and
      caps(files.FileRead) and
      caps(files.FileWrite) and
      caps(files.FileCreate) and
      caps(files.FileRemove) and
      caps(files.FileRename) and
      caps(files.FileStat) and
      caps(files.FileSync) and
      caps(files.FileChmod)

  fun o_nofollow(): I32 =>
    ifdef linux then
      ifdef x86 then I32(0x20000)
      elseif arm then I32(0x8000)
      else compile_error "unsupported linux architecture for O_NOFOLLOW"
      end
    elseif bsd or osx then
      I32(0x0100)
    else
      I32(0)
    end

  fun o_excl(): I32 =>
    ifdef linux then I32(0x80)
    elseif bsd or osx then I32(0x0800)
    else I32(0)
    end

  fun o_nonblock(): I32 =>
    ifdef linux then I32(0x800)
    elseif bsd or osx then I32(0x0004)
    else I32(0)
    end

  fun is_symlink_errno(err: I32): Bool =>
    ifdef linux then
      err == 40 // ELOOP
    elseif bsd or osx then
      // ELOOP (62) on BSD and macOS; FreeBSD and DragonFlyBSD also return
      // EMLINK (31).
      (err == 62) or (err == 31)
    else
      false
    end

  fun ewouldblock(): I32 =>
    ifdef linux then I32(11)
    elseif bsd or osx then I32(35)
    else I32(0)
    end

  fun fchmod_private(fd: I32): Bool =>
    ifdef posix then
      var r: I32 = -1
      repeat
        r = @fchmod(fd, private_mode())
      until (r == 0) or (not is_eintr()) end
      r == 0
    else false
    end

  fun open_dir_fd(path: files.FilePath): (_OwnedFD | String) =>
    if (not path.caps(files.FileLookup)) or (not path.caps(files.FileRead)) then
      return "checkpoint / storage / missing file capabilities"
    end
    ifdef posix then
      let flags =
        @ponyint_o_rdonly() or @ponyint_o_directory() or
          @ponyint_o_cloexec() or o_nofollow()
      var fd: I32 = -1
      repeat
        fd = @open(path.path.cstring(), flags)
      until (fd >= 0) or (not is_eintr()) end
      if fd < 0 then
        return "checkpoint / storage / invalid checkpoint directory"
      end
      _OwnedFD._create(fd)
    else
      "checkpoint / storage / unsupported platform"
    end

  fun sync_fd(
    handle: _OwnedFD box,
    caps: files.FileCaps box,
    err_msg: String)
    : (String | None)
  =>
    ifdef posix then
      let fd = handle.fd()
      if (not caps(files.FileSync)) or (fd < 0) then
        return err_msg
      end
      var r: I32 = -1
      repeat
        r = @fsync(fd)
      until (r == 0) or (not is_eintr()) end
      if r != 0 then return err_msg end
      None
    else
      "checkpoint / storage / unsupported platform"
    end

  fun sync_directory(
    dir_fd: _OwnedFD box,
    caps: files.FileCaps box)
    : (String | None)
  =>
    sync_fd(dir_fd, caps, "checkpoint / storage / directory sync failed")

  fun remove_regular(
    dir: files.Directory box,
    dir_fd: _OwnedFD box,
    name: String)
    : (Bool | String)
  =>
    let caps = dir.path.caps
    if (not caps(files.FileLookup)) or (not caps(files.FileStat)) or
      (not caps(files.FileRemove)) or (dir_fd.fd() < 0)
    then
      return "checkpoint / storage / remove failed"
    end
    match \exhaustive\ stat_at(dir, name)
    | let info: files.FileInfo =>
      if not is_regular(info) then
        return "checkpoint / storage / invalid " + name + " file"
      end
    | _StatMissing => return false
    | _StatError => return "checkpoint / storage / stat failed"
    end
    ifdef posix then
      if @unlinkat(dir_fd.fd(), name.cstring(), I32(0)) != 0 then
        if is_enoent() then return false end
        return "checkpoint / storage / remove failed"
      end
      true
    else
      "checkpoint / storage / unsupported platform"
    end

  fun open_private_create(
    dir: files.Directory box,
    dir_fd: _OwnedFD box,
    name: String)
    : (_OwnedFD | String)
  =>
    if (not has_caps(dir.path.caps)) or (dir_fd.fd() < 0) then
      return "checkpoint / storage / missing file capabilities"
    end
    ifdef posix then
      let flags =
        @ponyint_o_rdwr() or @ponyint_o_creat() or o_excl() or
          @ponyint_o_cloexec() or o_nofollow()
      var fd: I32 = -1
      repeat
        fd = @openat(dir_fd.fd(), name.cstring(), flags, private_mode())
      until (fd >= 0) or (not is_eintr()) end
      if fd < 0 then
        return "checkpoint / storage / create failed"
      end
      if not fchmod_private(fd) then
        @close(fd)
        @unlinkat(dir_fd.fd(), name.cstring(), I32(0))
        return "checkpoint / storage / mode failed"
      end
      _OwnedFD._create(fd)
    else
      "checkpoint / storage / unsupported platform"
    end

  fun open_readonly(
    dir: files.Directory box,
    dir_fd: _OwnedFD box,
    name: String)
    : (_OwnedFD | String)
  =>
    let caps = dir.path.caps
    if (not caps(files.FileLookup)) or (not caps(files.FileRead)) or
      (dir_fd.fd() < 0)
    then
      return "checkpoint / storage / missing file capabilities"
    end
    ifdef posix then
      let flags =
        @ponyint_o_rdonly() or @ponyint_o_cloexec() or o_nofollow() or
          o_nonblock()
      var fd: I32 = -1
      repeat
        fd = @openat(dir_fd.fd(), name.cstring(), flags)
      until (fd >= 0) or (not is_eintr()) end
      if fd < 0 then
        if is_symlink_errno(@pony_os_errno()) then
          return "checkpoint / storage / invalid checkpoint file"
        end
        return "checkpoint / storage / open failed"
      end
      _OwnedFD._create(fd)
    else
      "checkpoint / storage / unsupported platform"
    end

  fun rename_at(
    dir_fd: _OwnedFD box,
    caps: files.FileCaps box,
    from: String,
    to: String)
    : (String | None)
  =>
    if (not caps(files.FileLookup)) or (not caps(files.FileRename)) or
      (not caps(files.FileCreate)) or (dir_fd.fd() < 0)
    then
      return "checkpoint / storage / rename failed"
    end
    ifdef posix then
      if @renameat(dir_fd.fd(), from.cstring(), dir_fd.fd(), to.cstring()) != 0
      then
        return "checkpoint / storage / rename failed"
      end
      None
    else
      "checkpoint / storage / unsupported platform"
    end

  fun open_dir_validated(
    path: files.FilePath,
    observer: (_LockObserver | None) = None,
    create_lock: Bool = true)
    : ((files.Directory, _OwnedFD, _OwnedFD) | _StoreLocked | String)
  =>
    (let dir, let fd) =
      match \exhaustive\ reserve(path)
      | (let d: files.Directory, let f: _OwnedFD) => (d, f)
      | let err: (_StoreLocked | String) => return err
      end
    match \exhaustive\ _FileLocks.worker(dir, fd, create_lock)
    | let lock: _OwnedFD =>
      if _FileLocks.release(fd, observer) then return (dir, fd, lock) end
      lock.dispose()
      dir.dispose()
      fd.dispose()
      "checkpoint / storage / directory unlock failed"
    | let err: (_StoreLocked | String) =>
      dir.dispose()
      fd.dispose()
      err
    end

  // Without the directory lock, a worker and a receiver can each create
  // a different lock file in the same directory.
  fun reserve(path: files.FilePath)
    : ((files.Directory, _OwnedFD) | _StoreLocked | String)
  =>
    if not has_caps(path.caps) then
      return "checkpoint / storage / missing file capabilities"
    end
    (let dir, let dir_fd) =
      match \exhaustive\ open_directory(path)
      | let err: String => return err
      | (let d: files.Directory, let f: _OwnedFD) => (d, f)
      end
    match \exhaustive\ _FileLocks.exclusive(dir_fd.fd())
    | None => (dir, dir_fd)
    | let err: (_StoreLocked | String) =>
      dir.dispose()
      dir_fd.dispose()
      err
    end

  fun can_read_directory(caps: files.FileCaps box): Bool =>
    caps(files.FileLookup) and caps(files.FileRead) and caps(files.FileStat)

  fun open_directory(path: files.FilePath)
    : ((files.Directory, _OwnedFD) | String)
  =>
    if not can_read_directory(path.caps) then
      return "checkpoint / storage / missing file capabilities"
    end
    let pinfo =
      try
        let found = files.FileInfo(path)?
        if (not found.directory) or found.symlink then
          return "checkpoint / storage / invalid checkpoint directory"
        end
        found
      else
        return "checkpoint / storage / invalid checkpoint directory"
      end
    let dir_fd =
      match \exhaustive\ open_dir_fd(path)
      | let opened: _OwnedFD => opened
      | let err: String => return err
      end
    let dir =
      try files.Directory(path)?
      else
        dir_fd.dispose()
        return "checkpoint / storage / directory open failed"
      end
    let same_dir =
      try
        let dinfo = dir.info()?
        dinfo.directory and (not dinfo.symlink) and same_inode(pinfo, dinfo)
      else false
      end
    if not same_dir then
      dir.dispose()
      dir_fd.dispose()
      return "checkpoint / storage / invalid checkpoint directory"
    end
    (dir, dir_fd)

  fun open_regular_readonly(
    dir: files.Directory box,
    dir_fd: _OwnedFD box,
    name: String)
    : (_OwnedFD | String)
  =>
    match \exhaustive\ open_regular_sized(dir, dir_fd, name)
    | let err: String => err
    | (let fd: _OwnedFD, _) => fd
    end

  fun open_regular_sized(
    dir: files.Directory box,
    dir_fd: _OwnedFD box,
    name: String)
    : ((_OwnedFD, USize) | String)
  =>
    let before =
      match \exhaustive\ stat_at(dir, name)
      | let info: files.FileInfo =>
        if not is_regular(info) then
          return "checkpoint / storage / invalid checkpoint file"
        end
        info
      | _StatMissing => return "checkpoint / storage / open failed"
      | _StatError => return "checkpoint / storage / stat failed"
      end
    let fd =
      match \exhaustive\ open_readonly(dir, dir_fd, name)
      | let opened: _OwnedFD => opened
      | let err: String => return err
      end
    match \exhaustive\ stat_at(dir, name)
    | let after: files.FileInfo =>
      if (not is_regular(after)) or (not same_inode(before, after)) then
        fd.dispose()
        return "checkpoint / storage / invalid checkpoint file"
      end
    | _StatMissing | _StatError =>
      fd.dispose()
      return "checkpoint / storage / invalid checkpoint file"
    end
    (fd, before.size)

  fun write_and_rename(
    dir: files.Directory box,
    dir_fd: _OwnedFD box,
    tmp: String,
    dest: String,
    data: _Bytes)
    : (String | None)
  =>
    match remove_regular(dir, dir_fd, tmp)
    | let err: String => return err
    end
    let fd =
      match \exhaustive\ open_private_create(dir, dir_fd, tmp)
      | let opened: _OwnedFD => opened
      | let err: String => return err
      end
    let buf_cap = data.size().max(1).min(65_536)
    let output = _FileImageOutput(fd, dir.path.caps where cap = buf_cap)
    if not output.writev([as ByteSeq: data]) then
      output.dispose()
      remove_regular(dir, dir_fd, tmp)
      return "checkpoint / storage / write failed"
    end
    match output.sync_and_close()
    | let err: String =>
      output.dispose()
      remove_regular(dir, dir_fd, tmp)
      return err
    end
    match rename_at(dir_fd, dir.path.caps, tmp, dest)
    | let err: String =>
      remove_regular(dir, dir_fd, tmp)
      return err
    end
    None

primitive _FileLocks
  fun exclusive(fd: I32): (_StoreLocked | String | None) =>
    ifdef posix then
      // LOCK_EX (2) | LOCK_NB (4) = 6 on Linux, BSD, and macOS.
      var locked: I32 = -1
      repeat
        locked = @flock(fd, I32(6))
      until (locked == 0) or (not _StorageUtil.is_eintr()) end
      if locked == 0 then return None end
      if @pony_os_errno() == _StorageUtil.ewouldblock() then
        return _StoreLocked
      end
      "checkpoint / storage / lock failed"
    else
      "checkpoint / storage / unsupported platform"
    end

  fun release(fd: _OwnedFD box, observer: (_LockObserver | None)): Bool =>
    ifdef posix then
      match observer
      | let hook: _LockObserver => if hook.fail_unlock() then return false end
      end
      var result: I32 = -1
      repeat
        result = @flock(fd.fd(), I32(8)) // LOCK_UN
      until (result == 0) or (not _StorageUtil.is_eintr()) end
      result == 0
    else false
    end

  fun worker(dir: files.Directory box, fd: _OwnedFD box, create_lock: Bool)
    : (_OwnedFD | _StoreLocked | String)
  =>
    for markers in
      [ _LedgerNames.markers(); _OutputNames.markers(); _PairMarkers()
        recover val ["archive.id"] end ].values()
    do
      match _check(dir, markers)
      | let err: String => return err
      end
    end
    _acquire(dir, fd, "lock", create_lock)

  fun _check(dir: files.Directory box, markers: Array[String] val)
    : (String | None)
  =>
    for name in markers.values() do
      match \exhaustive\ _StorageUtil.stat_at(dir, name)
      | _StatMissing => None
      | _StatError => return "checkpoint / storage / stat failed"
      | let _: files.FileInfo =>
        return "checkpoint / storage / incompatible checkpoint format"
      end
    end
    None

  fun open_existing(dir: files.Directory box, fd: _OwnedFD box, name: String)
    : (_OwnedFD | _StoreLocked | String)
  =>
    _acquire(dir, fd, name, false)

  fun _acquire(
    dir: files.Directory box,
    dir_fd: _OwnedFD box,
    name: String,
    create_file: Bool)
    : (_OwnedFD | _StoreLocked | String)
  =>
    if (not _StorageUtil.has_caps(dir.path.caps)) or (dir_fd.fd() < 0) then
      return "checkpoint / storage / missing file capabilities"
    end
    ifdef posix then
      match \exhaustive\ _StorageUtil.stat_at(dir, name)
      | let existing: files.FileInfo =>
        if not _StorageUtil.is_regular(existing) then
          return "checkpoint / storage / invalid lock file"
        end
      | _StatMissing => None
      | _StatError => return "checkpoint / storage / lock stat failed"
      end
      let flags =
        @ponyint_o_rdwr() or @ponyint_o_cloexec() or
          (if create_file then @ponyint_o_creat() else I32(0) end) or
          _StorageUtil.o_nofollow() or _StorageUtil.o_nonblock()
      var fd: I32 = -1
      repeat
        fd =
          @openat(
            dir_fd.fd(), name.cstring(), flags, _StorageUtil.private_mode())
      until (fd >= 0) or (not _StorageUtil.is_eintr()) end
      if fd < 0 then
        if _StorageUtil.is_symlink_errno(@pony_os_errno()) then
          return "checkpoint / storage / invalid lock file"
        end
        return "checkpoint / storage / lock open failed"
      end
      match exclusive(fd)
      | let failure: (String | _StoreLocked) =>
        @close(fd)
        return failure
      end
      match \exhaustive\ _StorageUtil.stat_at(dir, name)
      | let info: files.FileInfo =>
        if not _StorageUtil.is_regular(info) then
          @close(fd)
          return "checkpoint / storage / invalid lock file"
        end
      | _StatMissing | _StatError =>
        @close(fd)
        return "checkpoint / storage / lock stat failed"
      end
      // Run after locking so a contending open does not change the mode.
      if create_file and (not _StorageUtil.fchmod_private(fd)) then
        @close(fd)
        return "checkpoint / storage / lock mode failed"
      end
      _OwnedFD._create(fd)
    else
      "checkpoint / storage / unsupported platform"
    end

class _FileImageOutput is _ImageOutput
  let _fd: _OwnedFD
  let _caps: files.FileCaps val
  let _writer: (_RawWriter | None)
  let _cap: USize
  embed _buf: Array[U8]
  var _failed: Bool = false
  var _closed: Bool = false

  new create(
    fd: _OwnedFD,
    caps: files.FileCaps val,
    writer: (_RawWriter | None) = None,
    cap: USize = 65_536)
  =>
    _fd = fd
    _caps = caps
    _writer = writer
    _cap = cap.max(1)
    _buf = Array[U8](_cap)

  fun ref writev(data: Array[ByteSeq] val): Bool =>
    if _failed or _closed or (not _caps(files.FileWrite)) then
      _failed = true
      return false
    end
    var i: USize = 0
    while i < data.size() do
      try
        let chunk = data(i)?
        let n = chunk.size()
        if n > 0 then
          if n <= (_cap - _buf.size()) then
            _copy_into_buf(chunk)
          else
            if (_buf.size() > 0) and (not _flush_buf()) then return false end
            if n >= _cap then
              if not _write_seq(chunk) then return false end
            else
              _copy_into_buf(chunk)
            end
          end
        end
      else
        _Unreachable()
      end
      i = i + 1
    end
    true

  fun ref flush(): (String | None) =>
    if _failed or _closed then
      return "checkpoint / storage / write failed"
    end
    if (_buf.size() > 0) and (not _flush_buf()) then
      return "checkpoint / storage / write failed"
    end
    None

  fun ref sync_and_close(): (String | None) =>
    if _failed or _closed then
      return "checkpoint / storage / sync failed"
    end
    if (_buf.size() > 0) and (not _flush_buf()) then
      dispose()
      return "checkpoint / storage / write failed"
    end
    match
      _StorageUtil.sync_fd(_fd, _caps, "checkpoint / storage / sync failed")
    | let err: String =>
      _failed = true
      dispose()
      return err
    end
    _closed = true
    _buf.clear()
    if not _fd.close_checked() then
      _failed = true
      return "checkpoint / storage / close failed"
    end
    None

  fun ref dispose() =>
    if not _closed then
      _closed = true
      _buf.clear()
      _fd.dispose()
    end

  fun ref _copy_into_buf(chunk: ByteSeq) =>
    let cur = _buf.size()
    match \exhaustive\ chunk
    | let s: String => s.array().copy_to(_buf, 0, cur, s.size())
    | let a: Array[U8] val => a.copy_to(_buf, 0, cur, a.size())
    end

  fun ref _flush_buf(): Bool =>
    let len = _buf.size()
    if len == 0 then return true end
    let n = _write_once(_buf.cpointer(), len)
    if (n <= 0) or (n.usize() > len) then
      _buf.clear()
      _failed = true
      return false
    end
    let wrote = n.usize()
    if wrote == len then
      _buf.clear()
      return true
    end
    let full: Array[U8] val = _buf.clone()
    _buf.clear()
    _write_seq(full.trim(wrote))

  fun ref _write_seq(data: ByteSeq): Bool =>
    var view = data
    while view.size() > 0 do
      let rem = view.size()
      let ptr =
        match \exhaustive\ view
        | let s: String => s.cpointer()
        | let a: Array[U8] val => a.cpointer()
        end
      let n = _write_once(ptr, rem)
      if (n <= 0) or (n.usize() > rem) then
        _failed = true
        return false
      end
      let wrote = n.usize()
      if wrote == rem then return true end
      view =
        match \exhaustive\ view
        | let s: String => s.trim(wrote)
        | let a: Array[U8] val => a.trim(wrote)
        end
    end
    true

  fun ref _write_once(ptr: Pointer[U8] tag, count: USize): ISize =>
    match _writer
    | let w: _RawWriter => return w(ptr, count)
    end
    ifdef posix then
      let fd = _fd.fd()
      if fd < 0 then return -1 end
      var n: ISize = -1
      repeat
        n = @write(fd, ptr, count)
      until (n >= 0) or (not _StorageUtil.is_eintr()) end
      n
    else -1
    end

class _FileImageInput is _ImageInput
  let _fd: _OwnedFD
  let _fill_size: USize
  var _window: USize
  let _empty: Array[U8] val = []
  var _buf: Array[U8] val = []
  var _offset: USize = 0
  var _errno: files.FileErrNo = files.FileOK
  var _closed: Bool = false

  new create(fd: _OwnedFD, fill_size: USize = 65_536) =>
    _fd = fd
    _fill_size = fill_size.max(1).min(65_536)
    _window = _fill_size

  fun errno(): files.FileErrNo => _errno

  fun ref read(len: USize): Array[U8] iso^ =>
    if _closed or (len == 0) or (_errno isnt files.FileOK) then
      if _errno is files.FileOK then _errno = files.FileError end
      return recover iso Array[U8] end
    end
    if _offset < _buf.size() then
      let avail = _buf.size() - _offset
      if len <= avail then
        let out = recover iso Array[U8](len) end
        out.copy_from(_buf, _offset, 0, len)
        _offset = _offset + len
        if _offset == _buf.size() then
          _buf = _empty
          _offset = 0
        end
        return consume out
      end
      return _drain_and_read(len, avail)
    end
    let window = _window
    if len >= window then
      let out = recover iso Array[U8](len) end
      let n = _read_once(out.cpointer(), len)
      if (n < 0) or (n.usize() > len) then
        _errno = files.FileError
        return recover iso Array[U8] end
      end
      if n == 0 then
        _errno = files.FileEOF
        return recover iso Array[U8] end
      end
      let got = n.usize()
      out.undefined(got)
      return consume out
    end
    let fresh = recover iso Array[U8](window) end
    let n = _read_once(fresh.cpointer(), window)
    if (n < 0) or (n.usize() > window) then
      _errno = files.FileError
      return recover iso Array[U8] end
    end
    if n == 0 then
      _errno = files.FileEOF
      return recover iso Array[U8] end
    end
    let filled = n.usize()
    fresh.undefined(filled)
    let fresh_val: Array[U8] val = consume fresh
    let take = len.min(filled)
    let out = recover iso Array[U8](take) end
    out.copy_from(fresh_val, 0, 0, take)
    if take == filled then
      _buf = _empty
      _offset = 0
    else
      _buf = fresh_val
      _offset = take
    end
    consume out

  fun ref _drain_and_read(len: USize, avail: USize): Array[U8] iso^ =>
    let out = recover iso Array[U8](len) end
    out.copy_from(_buf, _offset, 0, avail)
    _buf = _empty
    _offset = 0
    let rem = len - avail
    let window = _window
    if rem >= window then
      let tail = recover iso Array[U8](rem) end
      let n = _read_once(tail.cpointer(), rem)
      if (n < 0) or (n.usize() > rem) then
        _errno = files.FileError
        return recover iso Array[U8] end
      end
      if n == 0 then return consume out end
      let got = n.usize()
      tail.undefined(got)
      let tail_val: Array[U8] val = consume tail
      out.copy_from(tail_val, 0, avail, got)
      return consume out
    end
    let fresh = recover iso Array[U8](window) end
    let n = _read_once(fresh.cpointer(), window)
    if (n < 0) or (n.usize() > window) then
      _errno = files.FileError
      return recover iso Array[U8] end
    end
    if n == 0 then return consume out end
    let filled = n.usize()
    fresh.undefined(filled)
    let fresh_val: Array[U8] val = consume fresh
    let take = rem.min(filled)
    out.copy_from(fresh_val, 0, avail, take)
    if take == filled then
      _buf = _empty
      _offset = 0
    else
      _buf = fresh_val
      _offset = take
    end
    consume out

  fun ref _read_once(dst: Pointer[U8] tag, count: USize): ISize =>
    ifdef posix then
      let fd = _fd.fd()
      if fd < 0 then return -1 end
      var n: ISize = -1
      repeat
        n = @read(fd, dst, count)
      until (n >= 0) or (not _StorageUtil.is_eintr()) end
      // A short physical read can make the next logical request tiny.
      // Keep prefetch from allocating a full buffer for every such request.
      if n > 0 then _window = _fill_size.min(n.usize() * 2) end
      n
    else -1
    end

  fun ref dispose() =>
    if not _closed then
      _closed = true
      _buf = _empty
      _offset = 0
      _fd.dispose()
    end

primitive _Storage
  fun open(path: files.FilePath): (_CheckpointStore | _StoreLocked | String) =>
    (let dir, let dir_fd, let lock) =
      match \exhaustive\ _StorageUtil.open_dir_validated(path)
      | (let d: files.Directory, let dfd: _OwnedFD, let l: _OwnedFD) =>
        (d, dfd, l)
      | _StoreLocked => return _StoreLocked
      | let err: String => return err
      end
    match _open_validated(dir, dir_fd)
    | let err: String =>
      lock.dispose()
      dir.dispose()
      dir_fd.dispose()
      err
    else
      _CheckpointStore._create(dir, dir_fd, lock)
    end

  fun _open_validated(
    dir: files.Directory box,
    dir_fd: _OwnedFD box)
    : (String | None)
  =>
    match check_current(dir)
    | let err: String => return err
    end
    match \exhaustive\ _StorageUtil.remove_regular(dir, dir_fd, "pending")
    | true =>
      match _StorageUtil.sync_directory(dir_fd, dir.path.caps)
      | let err: String => return err
      end
    | false => None
    | let err: String => return err
    end
    None

  fun check_current(dir: files.Directory box): (String | None) =>
    for foreign in ["epoch"; "prepared"; "epoch.pending"].values() do
      match \exhaustive\ _StorageUtil.stat_at(dir, foreign)
      | let _: files.FileInfo =>
        return "checkpoint / storage / incompatible checkpoint format"
      | _StatMissing => None
      | _StatError => return "checkpoint / storage / stat failed"
      end
    end
    match \exhaustive\ _StorageUtil.stat_at(dir, "current")
    | let current: files.FileInfo =>
      if not _StorageUtil.is_regular(current) then
        return "checkpoint / storage / invalid checkpoint file"
      end
    | _StatMissing => None
    | _StatError => return "checkpoint / storage / stat failed"
    end
    None

class _CheckpointStore
  let _dir: files.Directory
  let _dir_fd: _OwnedFD
  let _lock: _OwnedFD
  var _active: (_StoreSnapshot | _StoreRestore | None) = None
  var _closed: Bool = false

  new _create(dir: files.Directory, dir_fd: _OwnedFD, lock: _OwnedFD) =>
    _dir = dir
    _dir_fd = dir_fd
    _lock = lock

  fun has_checkpoint(): (Bool | String) =>
    if _closed then return "checkpoint / storage / store closed" end
    if _active isnt None then return "checkpoint / storage / store busy" end
    match \exhaustive\ _StorageUtil.stat_at(_dir, "current")
    | let info: files.FileInfo =>
      if not _StorageUtil.is_regular(info) then
        return "checkpoint / storage / invalid checkpoint file"
      end
      true
    | _StatMissing => false
    | _StatError => "checkpoint / storage / stat failed"
    end

  fun ref snapshot(
    driver: _Driver,
    max_entries: USize = 64,
    max_bytes: USize = 262_144,
    ops: (_StoreOps | None) = None)
    : (_StoreSnapshot | _DriverBusy | String)
  =>
    if _closed then return "checkpoint / storage / store closed" end
    if _active isnt None then return "checkpoint / storage / store busy" end
    let prepared =
      match \exhaustive\
        _Checkpoint._prepare_snapshot(driver, max_entries, max_bytes)
      | let p: _PreparedSnapshot => p
      | _DriverBusy => return _DriverBusy
      | let err: String => return err
      end
    match _StorageUtil.remove_regular(_dir, _dir_fd, "pending")
    | let err: String =>
      prepared.cancel()
      return err
    end
    let fd =
      match \exhaustive\
        _StorageUtil.open_private_create(_dir, _dir_fd, "pending")
      | let opened: _OwnedFD => opened
      | let err: String =>
        prepared.cancel()
        return err
      end
    let output = _FileImageOutput(fd, _dir.path.caps)
    let snap =
      match \exhaustive\ prepared._start(output where auto_unpause = false)
      | let started: _Snapshot => started
      | let err: String =>
        output.dispose()
        _remove_pending()
        return err
      end
    let op = _StoreSnapshot._create(this, snap, output, ops)
    _active = op
    op

  fun ref restore(
    spec: _CheckpointSpec,
    max_entries: USize = 64,
    max_bytes: USize = 262_144)
    : (_StoreRestore | _NoCheckpoint | String)
  =>
    if _closed then return "checkpoint / storage / store closed" end
    if _active isnt None then return "checkpoint / storage / store busy" end
    if (max_entries == 0) or (max_bytes == 0) then
      return "checkpoint / read / invalid budget"
    end
    match \exhaustive\ _StorageUtil.stat_at(_dir, "current")
    | let info: files.FileInfo =>
      if not _StorageUtil.is_regular(info) then
        return "checkpoint / storage / invalid checkpoint file"
      end
    | _StatMissing => return _NoCheckpoint
    | _StatError => return "checkpoint / storage / stat failed"
    end
    let fd =
      match \exhaustive\
        _StorageUtil.open_regular_readonly(_dir, _dir_fd, "current")
      | let opened: _OwnedFD => opened
      | let err: String => return err
      end
    let input = _FileImageInput(fd)
    let rest =
      match \exhaustive\
        _Checkpoint.restore(spec, input, max_entries, max_bytes)
      | let started: _Restore => started
      | let err: String =>
        input.dispose()
        return err
      end
    let op = _StoreRestore._create(this, rest, input)
    _active = op
    op

  fun ref dispose() =>
    if _closed then return end
    // Abort before closing so an unrenamed snapshot can remove "pending"
    // while the directory and lock remain open.
    match \exhaustive\ _active
    | let s: _StoreSnapshot => s.abort()
    | let r: _StoreRestore => r.abort()
    | None => None
    end
    _closed = true
    _lock.dispose()
    _dir_fd.dispose()
    _dir.dispose()

  fun ref _rename_pending(): (String | None) =>
    if _closed then return "checkpoint / storage / store closed" end
    _StorageUtil.rename_at(_dir_fd, _dir.path.caps, "pending", "current")

  fun ref _remove_pending() =>
    if not _closed then
      _StorageUtil.remove_regular(_dir, _dir_fd, "pending")
    end

  fun ref _sync_dir(): (String | None) =>
    if _closed then return "checkpoint / storage / store closed" end
    _StorageUtil.sync_directory(_dir_fd, _dir.path.caps)

  fun ref _clear_active(op: (_StoreSnapshot | _StoreRestore)) =>
    match (_active, op)
    | (let a: _StoreSnapshot, let b: _StoreSnapshot) =>
      if a is b then _active = None end
    | (let a: _StoreRestore, let b: _StoreRestore) =>
      if a is b then _active = None end
    end

class _StoreSnapshotWorking
  let store: _CheckpointStore
  let snap: _Snapshot
  let output: _FileImageOutput
  let ops: (_StoreOps | None)

  new create(
    store': _CheckpointStore,
    snap': _Snapshot,
    output': _FileImageOutput,
    ops': (_StoreOps | None))
  =>
    store = store'
    snap = snap'
    output = output'
    ops = ops'

class _StoreSnapshotPublishing
  let store: _CheckpointStore
  let snap: _Snapshot
  let output: _FileImageOutput
  let ops: (_StoreOps | None)
  var renamed: Bool = false

  new create(
    store': _CheckpointStore,
    snap': _Snapshot,
    output': _FileImageOutput,
    ops': (_StoreOps | None))
  =>
    store = store'
    snap = snap'
    output = output'
    ops = ops'

primitive _StoreSnapshotDone
primitive _StoreSnapshotAborted

class val _StoreSnapshotFailed
  let reason: String

  new val create(reason': String) => reason = reason'

type _StoreSnapshotState is
  ( _StoreSnapshotWorking
  | _StoreSnapshotPublishing
  | _StoreSnapshotDone
  | _StoreSnapshotAborted
  | _StoreSnapshotFailed )

class _StoreSnapshot
  let _position: U64
  var _state: _StoreSnapshotState

  new _create(
    store: _CheckpointStore,
    snap: _Snapshot,
    output: _FileImageOutput,
    ops: (_StoreOps | None))
  =>
    _position = snap.position()
    _state = _StoreSnapshotWorking(store, snap, output, ops)

  fun position(): U64 => _position

  fun ref step(): (_StepProgress | _StepDone | String) =>
    let work =
      match \exhaustive\ _state
      | let active: _StoreSnapshotWorking => active
      | let _: _StoreSnapshotPublishing =>
        return "checkpoint / write / snapshot publish in progress"
      | _StoreSnapshotDone =>
        return "checkpoint / write / snapshot already finished"
      | _StoreSnapshotAborted => return "checkpoint / write / snapshot aborted"
      | let failed: _StoreSnapshotFailed => return failed.reason
      end
    match \exhaustive\ work.snap.step()
    | _StepProgress => _StepProgress
    | let err: String =>
      work.snap.abort()
      work.output.dispose()
      work.store._remove_pending()
      work.store._clear_active(this)
      _state = _StoreSnapshotFailed(err)
      err
    | _StepDone =>
      let pub =
        _StoreSnapshotPublishing(work.store, work.snap, work.output, work.ops)
      _state = pub
      _publish(pub)
    end

  fun ref abort() =>
    match \exhaustive\ _state
    | let work: _StoreSnapshotWorking =>
      _state = _StoreSnapshotAborted
      work.snap.abort()
      work.output.dispose()
      work.store._remove_pending()
      work.store._clear_active(this)
    | let pub: _StoreSnapshotPublishing =>
      _state = _StoreSnapshotAborted
      pub.snap.abort()
      pub.output.dispose()
      if not pub.renamed then pub.store._remove_pending() end
      pub.store._clear_active(this)
    | _StoreSnapshotDone
    | _StoreSnapshotAborted
    | let _: _StoreSnapshotFailed => None
    end

  fun ref _publish(pub: _StoreSnapshotPublishing): (_StepDone | String) =>
    match pub.output.flush()
    | let err: String => return _fail_pre_rename(pub, err)
    end
    match pub.ops
    | let hooks: _StoreOps =>
      match hooks.after_write()
      | let err: String => return _fail_pre_rename(pub, err)
      end
      match _check_publishing(pub)
      | let err: String => return err
      end
      match pub.snap._check_finished_paused()
      | let err: String => return _fail_pre_rename(pub, err)
      end
    end
    match pub.output.sync_and_close()
    | let err: String => return _fail_pre_rename(pub, err)
    end
    match pub.ops
    | let hooks: _StoreOps =>
      match hooks.after_sync()
      | let err: String => return _fail_pre_rename(pub, err)
      end
      match _check_publishing(pub)
      | let err: String => return err
      end
    end
    match pub.snap._check_finished_paused()
    | let err: String => return _fail_pre_rename(pub, err)
    end
    match pub.store._rename_pending()
    | let err: String => return _fail_pre_rename(pub, err)
    end
    pub.renamed = true
    match pub.ops
    | let hooks: _StoreOps =>
      match hooks.after_rename()
      | let err: String => return _fail_post_rename(pub, err)
      end
      match _check_publishing(pub)
      | let err: String => return err
      end
    end
    match pub.store._sync_dir()
    | let err: String => return _fail_post_rename(pub, err)
    end
    pub.store._clear_active(this)
    match pub.snap._release_pause()
    | let err: String =>
      _state = _StoreSnapshotFailed(err)
      return err
    end
    match pub.ops
    | let hooks: _StoreOps =>
      match hooks.after_publish()
      | let err: String => return _fail_post_rename(pub, err)
      end
      match _check_publishing(pub)
      | let err: String => return err
      end
    end
    _state = _StoreSnapshotDone
    _StepDone

  fun _check_publishing(pub: _StoreSnapshotPublishing box): (String | None) =>
    match \exhaustive\ _state
    | let current: _StoreSnapshotPublishing box =>
      if current is pub then return None end
      _Unreachable()
      "checkpoint / write / invalid snapshot state"
    | let _: _StoreSnapshotWorking box =>
      _Unreachable()
      "checkpoint / write / invalid snapshot state"
    | _StoreSnapshotDone => "checkpoint / write / snapshot already finished"
    | _StoreSnapshotAborted => "checkpoint / write / snapshot aborted"
    | let failed: _StoreSnapshotFailed => failed.reason
    end

  fun ref _fail_pre_rename(
    pub: _StoreSnapshotPublishing,
    reason: String)
    : String
  =>
    match _check_publishing(pub)
    | let err: String => return err
    end
    pub.snap.abort()
    pub.output.dispose()
    pub.store._remove_pending()
    pub.store._clear_active(this)
    _state = _StoreSnapshotFailed(reason)
    reason

  fun ref _fail_post_rename(
    pub: _StoreSnapshotPublishing,
    reason: String)
    : String
  =>
    match _check_publishing(pub)
    | let err: String => return err
    end
    pub.snap.abort()
    pub.store._clear_active(this)
    _state = _StoreSnapshotFailed(reason)
    reason

class _StoreRestoreLoading
  let store: _CheckpointStore
  let restore: _Restore
  let input: _FileImageInput

  new create(
    store': _CheckpointStore,
    restore': _Restore,
    input': _FileImageInput)
  =>
    store = store'
    restore = restore'
    input = input'

primitive _StoreRestoreDone
primitive _StoreRestoreAborted

class val _StoreRestoreFailed
  let reason: String

  new val create(reason': String) => reason = reason'

type _StoreRestoreState is
  ( _StoreRestoreLoading
  | _StoreRestoreDone
  | _StoreRestoreAborted
  | _StoreRestoreFailed )

class _StoreRestore
  var _state: _StoreRestoreState

  new _create(
    store: _CheckpointStore,
    restore: _Restore,
    input: _FileImageInput)
  =>
    _state = _StoreRestoreLoading(store, restore, input)

  fun ref step(): (_StepProgress | _Driver iso^ | String) =>
    let work =
      match \exhaustive\ _state
      | let active: _StoreRestoreLoading => active
      | _StoreRestoreDone =>
        return "checkpoint / read / restore already finished"
      | _StoreRestoreAborted => return "checkpoint / read / restore aborted"
      | let failed: _StoreRestoreFailed => return failed.reason
      end
    match \exhaustive\ work.restore.step()
    | _StepProgress => _StepProgress
    | let driver: _Driver iso =>
      work.input.dispose()
      work.store._clear_active(this)
      _state = _StoreRestoreDone
      consume driver
    | let err: String =>
      work.input.dispose()
      work.store._clear_active(this)
      _state = _StoreRestoreFailed(err)
      err
    end

  fun ref abort() =>
    match \exhaustive\ _state
    | let work: _StoreRestoreLoading =>
      _state = _StoreRestoreAborted
      work.restore.abort()
      work.input.dispose()
      work.store._clear_active(this)
    | _StoreRestoreDone
    | _StoreRestoreAborted
    | let _: _StoreRestoreFailed => None
    end
