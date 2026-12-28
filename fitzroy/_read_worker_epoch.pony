type _WorkerNames is (_OutputNames | _PairNames)

primitive _ReadWorkerEpoch
  fun apply[N: _WorkerNames](d: _StoreDirectory[N]): (_Bytes | String) =>
    let names = d.names
    if d.io.fail("open") then return _error(names) end
    let fd =
      match \exhaustive\
        _StorageUtil.open_regular_readonly(d.dir, d.fd, names.manifest())
      | let err: String => return err
      | let file: _OwnedFD => file
      end
    let result = read(names, _FileImageInput(fd, 1), d.io)
    if (not fd.close_checked()) or d.io.fail("read-close") then
      return names.prefix() + names.document() + " close failed"
    end
    result

  fun read(names: _WorkerNames, input: _ImageInput, io: _LedgerIO)
    : (_Bytes | String)
  =>
    if io.fail("read") then return _error(names) end
    match \exhaustive\ _ExactRead(input, names.epoch_size())
    | _ImageInvalid => _invalid(names)
    | _ImageIOError => _error(names)
    | let data: _Bytes =>
      if io.fail("eof") then return _error(names) end
      match \exhaustive\ _ExactRead.eof(input)
      | _ImageInvalid => _invalid(names)
      | _ImageIOError => _error(names)
      | None => data
      end
    end

  fun _invalid(names: _WorkerNames): String =>
    names.prefix() + "invalid " + names.document()

  fun _error(names: _WorkerNames): String =>
    names.prefix() + names.document() + " read failed"
