use files = "files"

primitive _LedgerManifestIO
  fun read(d: _LedgerDirectory): (_LedgerManifest | String) =>
    if d.io.fail("open") then return _read_error() end
    let fd =
      match \exhaustive\
        _StorageUtil.open_regular_readonly(d.dir, d.fd, _LedgerNames.manifest())
      | let _: String => return "receiver / storage / manifest open failed"
      | let file: _OwnedFD => file
      end
    read_open(fd, d.io)

  fun read_open(fd: _OwnedFD, io: _LedgerIO): (_LedgerManifest | String) =>
    let result = _read_fd(fd, io)
    if (not fd.close_checked()) or io.fail("read-close") then
      return _close_error()
    end
    match \exhaustive\ result
    | let err: String => err
    | let bytes: _Bytes =>
      match \exhaustive\ _LedgerManifestFile.decode(bytes)
      | let valid: _LedgerManifest => valid
      | _ManifestVersion => "receiver / storage / unsupported manifest version"
      | _ManifestDigestError => "receiver / storage / digest failed"
      | _ManifestInvalid => _invalid()
      end
    end

  fun _read_fd(fd: _OwnedFD, io: _LedgerIO): (_Bytes | String) =>
    // Prevent prefetch beyond the first byte past the manifest size limit.
    _read(_FileImageInput(fd, 1), io)

  fun _read(input: _ImageInput, io: _LedgerIO): (_Bytes | String) =>
    var window: USize = 65_536
    let limit = _LedgerManifestFile.max_size() + 1
    let data = recover iso Array[U8] end
    while data.size() < limit do
      if io.fail("read") then return _read_error() end
      let request = (limit - data.size()).min(window)
      let bytes: _Bytes = input.read(request)
      match input.errno()
      | files.FileEOF =>
        if bytes.size() != 0 then return _read_error() end
        return consume data
      | files.FileOK =>
        if (bytes.size() == 0) or (bytes.size() > request) then
          return _read_error()
        end
        // Bound cumulative allocation on repeated short reads.
        window = (bytes.size() * 2).min(65_536)
        data.copy_from(bytes, 0, data.size(), bytes.size())
      else return _read_error()
      end
    end
    _invalid()

  fun install(
    d: _LedgerDirectory,
    state: _LedgerManifest,
    prefix: String = "")
    : (String | None)
  =>
    let io = d.io.scoped(prefix)
    let bytes =
      match \exhaustive\ _LedgerManifestFile.encode(state)
      | let data: _Bytes => data
      | let _: _ManifestError => return "receiver / storage / encode failed"
      end
    _StoreFiles.install(d, bytes, io)

  fun _read_error(): String => "receiver / storage / manifest read failed"
  fun _close_error(): String => "receiver / storage / manifest close failed"
  fun _invalid(): String => "receiver / storage / invalid manifest"
