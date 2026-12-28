use files = "files"

primitive _StoreFiles
  fun open[N: _StoreNames](
    path: files.FilePath,
    names: N,
    provision: Bool,
    ops: (_LedgerOps | None))
    : ((_StoreDirectory[N], _ProvisionStage) | _StoreLocked | String)
  =>
    match \exhaustive\ _StorageUtil.reserve(path)
    | _StoreLocked => _StoreLocked
    | let _: String => names.prefix() + "directory reservation failed"
    | (let dir: files.Directory, let fd: _OwnedFD) =>
      let directory = _StoreDirectory[N]._create(names, dir, fd, _LedgerIO(ops))
      match \exhaustive\ directory._claim(provision)
      | let stage: _ProvisionStage => (directory, stage)
      | let err: (_StoreLocked | String) =>
        directory.dispose()
        err
      end
    end

  fun confirm[N: _StoreNames](d: _StoreDirectory[N], stage: _ProvisionStage)
    : (String | None)
  =>
    if stage is _ExistingLedger then return None end
    if d.io.fail("remove") then
      return d.names.prefix() + "marker removal failed"
    end
    match _StorageUtil.remove_regular(d.dir, d.fd, d.names.marker())
    | true => d.io.after("remove")
    else return d.names.prefix() + "marker removal failed"
    end
    sync(d, "confirm")

  fun install[N: _StoreNames](
    d: _StoreDirectory[N],
    bytes: _Bytes,
    io: _LedgerIO)
    : (String | None)
  =>
    let names = d.names
    let tmp = names.temp()
    if io.fail("clean") then return names.prefix() + "cleanup failed" end
    match _StorageUtil.remove_regular(d.dir, d.fd, tmp)
    | let _: String => return names.prefix() + "cleanup failed"
    end
    if io.fail("create") then return _file_error(names, "create") end
    let fd =
      match \exhaustive\ _StorageUtil.open_private_create(d.dir, d.fd, tmp)
      | let _: String => return _file_error(names, "create")
      | let file: _OwnedFD => file
      end
    io.after("create")
    let result = _write(fd, d.dir.path.caps, bytes, io, names)
    let closed = fd.close_checked()
    if result isnt None then return result end
    if (not closed) or io.fail("close") then
      return _file_error(names, "close")
    end
    io.after("close")
    if io.fail("rename") then return names.prefix() + "rename failed" end
    let name = names.manifest()
    match _StorageUtil.rename_at(d.fd, d.dir.path.caps, tmp, name)
    | let _: String => return names.prefix() + "rename failed"
    end
    io.after("rename")
    _sync(d, "publish", io)

  fun _write(
    fd: _OwnedFD,
    caps: files.FileCaps val,
    bytes: _Bytes,
    io: _LedgerIO,
    names: _StoreNames)
    : (String | None)
  =>
    let output = _FileImageOutput(fd, caps where cap = bytes.size().min(65_536))
    if io.fail("write") or (not output.writev([bytes])) then
      return _file_error(names, "write")
    end
    if io.fail("flush") or (output.flush() isnt None) then
      return _file_error(names, "flush")
    end
    io.after("write")
    let err_msg = names.sync_error()
    let result =
      if io.fail("sync") then err_msg
      else _StorageUtil.sync_fd(fd, caps, err_msg)
      end
    match result
    | let err: String => return err
    end
    io.after("sync")
    None

  fun sync[N: _StoreNames](d: _StoreDirectory[N], point: String)
    : (String | None)
  =>
    _sync(d, point, d.io)

  fun _sync[N: _StoreNames](
    d: _StoreDirectory[N],
    point: String,
    io: _LedgerIO)
    : (String | None)
  =>
    let names = d.names
    let result =
      if io.fail(point) then names.sync_error()
      else _StorageUtil.sync_directory(d.fd, d.dir.path.caps)
      end
    match result
    | let _: String => return names.prefix() + "directory sync failed"
    end
    io.after(point)
    None

  fun _file_error(names: _StoreNames, op: String): String =>
    names.prefix() + names.document() + " " + op + " failed"
