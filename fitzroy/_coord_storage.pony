use buffered = "buffered"
use crypto = "crypto"
use files = "files"

class val _EpochRecord
  let role: _CoordRole
  let cluster_id: _Bytes
  let epoch: U64
  let min_peer_epoch: U64
  let spec_digest: _Bytes

  new val create(
    role': _CoordRole,
    cluster_id': _Bytes,
    epoch': U64,
    min_peer_epoch': U64,
    spec_digest': _Bytes)
  =>
    role = role'
    cluster_id = cluster_id'
    epoch = epoch'
    min_peer_epoch = min_peer_epoch'
    spec_digest = spec_digest'

  fun valid_self(expected_role: _CoordRole): Bool =>
    if (role isnt expected_role) or (not _ClusterIdBytes.valid(cluster_id)) or
      (epoch == 0) or (spec_digest.size() != 32)
    then
      return false
    end
    match \exhaustive\ role
    | _CoordConnectorRole => min_peer_epoch <= epoch
    | _CoordListenerRole => min_peer_epoch == 0
    end

  fun valid_for(expected_role: _CoordRole, expected_digest: _Bytes): Bool =>
    valid_self(expected_role) and
      _DigestBytes.equal(spec_digest, expected_digest)

primitive _EpochFile
  fun magic(): String => "FZEP\x01"
  fun size(): USize => 102

  fun encode(record: _EpochRecord): (_Bytes | String) =>
    if not record.valid_self(record.role) then
      return "checkpoint / storage / invalid epoch record"
    end
    _encode(record, magic())

  fun _encode(record: _EpochRecord, prefix: String): (_Bytes | String) =>
    let w: buffered.Writer = buffered.Writer
    w.write(prefix)
    w.u8(_CoordRoleByte(record.role))
    w.write(record.cluster_id)
    w.u64_be(record.epoch)
    w.u64_be(record.min_peer_epoch)
    w.write(record.spec_digest)
    let header_chunks: Array[ByteSeq] val = w.done()
    let out = recover iso Array[U8](size()) end
    try
      let digest = crypto.Digest.sha256()?
      for chunk in header_chunks.values() do
        digest.append(chunk)?
        match \exhaustive\ chunk
        | let arr: Array[U8] val =>
          out.copy_from(arr, 0, out.size(), arr.size())
        | let s: String =>
          let bytes = s.array()
          out.copy_from(bytes, 0, out.size(), bytes.size())
        end
      end
      let sum = digest.final()?
      out.copy_from(sum, 0, out.size(), sum.size())
      consume out
    else
      "checkpoint / storage / digest failed"
    end

  fun decode(
    bytes: _Bytes,
    expected_role: _CoordRole,
    expected_digest: _Bytes)
    : (_EpochRecord | String)
  =>
    match \exhaustive\ _parse(bytes, magic())
    | let err: String => err
    | let rec: _EpochRecord =>
      if not rec.valid_for(expected_role, expected_digest) then
        return "checkpoint / storage / incompatible epoch file"
      end
      rec
    end

  // Raw coordinated records require a positive epoch. For a newly provisioned
  // pair with committed output, epoch and min_peer_epoch are both zero.
  fun _parse(bytes: _Bytes, prefix: String): (_EpochRecord | String) =>
    if bytes.size() != size() then
      return "checkpoint / storage / invalid epoch file"
    end
    if String.from_array(bytes.trim(0, 5)) != prefix then
      return "checkpoint / storage / invalid epoch file"
    end
    let sum =
      try
        crypto.Digest.sha256()? .> append(bytes.trim(0, 70))?.final()?
      else
        return "checkpoint / storage / digest failed"
      end
    if not _DigestBytes.equal(sum, bytes.trim(70, 102)) then
      return "checkpoint / storage / invalid epoch file"
    end
    try
      let role =
        match \exhaustive\ _CoordRoleByte.from_u8(bytes(5)?)
        | let found: _CoordRole => found
        | None => return "checkpoint / storage / invalid epoch file"
        end
      let cluster_id = bytes.trim(6, 22)
      let ep_raw = bytes.read_u64(22)?
      let epoch = ifdef littleendian then ep_raw.bswap() else ep_raw end
      let min_raw = bytes.read_u64(30)?
      let min_peer = ifdef littleendian then min_raw.bswap() else min_raw end
      let spec_digest = bytes.trim(38, 70)
      _EpochRecord(role, cluster_id, epoch, min_peer, spec_digest)
    else
      _Unreachable()
      "checkpoint / storage / invalid epoch file"
    end

  fun read(
    dir: files.Directory box,
    dir_fd: _OwnedFD box,
    expected_role: _CoordRole,
    expected_digest: _Bytes)
    : (_EpochRecord | String)
  =>
    let fd =
      match \exhaustive\
        _StorageUtil.open_regular_readonly(dir, dir_fd, "epoch")
      | let opened: _OwnedFD => opened
      | let err: String => return err
      end
    let input = _FileImageInput(fd, size() + 1)
    let buf = recover iso Array[U8](size() + 1) end
    while buf.size() < (size() + 1) do
      let want = (size() + 1) - buf.size()
      let chunk: _Bytes = input.read(want)
      match input.errno()
      | files.FileOK =>
        if (chunk.size() == 0) or (chunk.size() > want) then
          input.dispose()
          return "checkpoint / storage / read failed"
        end
        buf.copy_from(chunk, 0, buf.size(), chunk.size())
      | files.FileEOF =>
        if chunk.size() != 0 then
          input.dispose()
          return "checkpoint / storage / read failed"
        end
        break
      else
        input.dispose()
        return "checkpoint / storage / read failed"
      end
    end
    input.dispose()
    decode(consume buf, expected_role, expected_digest)

// open reads image headers only. restore_current and roll_forward_prepared
// verify checkpoint bodies, trailing SHA-256 digests, and EOF.
primitive _CoordinatedStorage
  fun open(
    path: files.FilePath,
    spec: _CoordinatedSpec,
    hooks: (_CoordStoreHooks | None) = None)
    : (_CoordinatedStore | _StoreLocked | String)
  =>
    (let dir, let dir_fd, let lock) =
      match \exhaustive\ _StorageUtil.open_dir_validated(path)
      | (let d: files.Directory, let dfd: _OwnedFD, let l: _OwnedFD) =>
        (d, dfd, l)
      | _StoreLocked => return _StoreLocked
      | let err: String => return err
      end
    match \exhaustive\ _open_validated(dir, dir_fd, spec)
    | (let ep: (_EpochRecord | None), let cur: (_ImageMeta | None),
      let prep: (_ImageMeta | None))
    =>
      _CoordinatedStore._create(dir, dir_fd, lock, spec, ep, cur, prep, hooks)
    | let err: String =>
      lock.dispose()
      dir.dispose()
      dir_fd.dispose()
      err
    end

  fun _open_validated(
    dir: files.Directory box,
    dir_fd: _OwnedFD box,
    spec: _CoordinatedSpec)
    : (((_EpochRecord | None), (_ImageMeta | None), (_ImageMeta | None))
      | String)
  =>
    let has_epoch =
      match \exhaustive\ _check_regular(dir, "epoch")
      | let present: Bool => present
      | let err: String => return err
      end
    let has_current =
      match \exhaustive\ _check_regular(dir, "current")
      | let present: Bool => present
      | let err: String => return err
      end
    let has_prepared =
      match \exhaustive\ _check_regular(dir, "prepared")
      | let present: Bool => present
      | let err: String => return err
      end
    let has_pending =
      match \exhaustive\ _check_regular(dir, "pending")
      | let present: Bool => present
      | let err: String => return err
      end
    let has_epoch_pending =
      match \exhaustive\ _check_regular(dir, "epoch.pending")
      | let present: Bool => present
      | let err: String => return err
      end
    if has_prepared and (spec.role is _CoordConnectorRole) then
      return "checkpoint / storage / invalid prepared file"
    end
    if (not has_epoch) and (has_current or has_prepared) then
      return "checkpoint / storage / incompatible checkpoint format"
    end
    let epoch_rec: (_EpochRecord | None) =
      if has_epoch then
        match \exhaustive\
          _EpochFile.read(dir, dir_fd, spec.role, spec.spec_digest)
        | let rec: _EpochRecord => rec
        | let err: String => return err
        end
      else
        None
      end
    let cur_meta: (_ImageMeta | None) =
      if has_current then
        match \exhaustive\ _probe(dir, dir_fd, "current", spec)
        | let found: _ImageMeta => found
        | let err: String => return err
        end
      else
        None
      end
    let prep_meta: (_ImageMeta | None) =
      if has_prepared then
        match \exhaustive\ _probe(dir, dir_fd, "prepared", spec)
        | let found: _ImageMeta => found
        | let err: String => return err
        end
      else
        None
      end
    match _check_open_invariants(spec.role, epoch_rec, cur_meta, prep_meta)
    | let err: String => return err
    end
    // Clean up transient files only after all open validations pass.
    var removed = false
    if has_pending then
      match \exhaustive\ _StorageUtil.remove_regular(dir, dir_fd, "pending")
      | true => removed = true
      | false => None
      | let err: String => return err
      end
    end
    if has_epoch_pending then
      match \exhaustive\
        _StorageUtil.remove_regular(dir, dir_fd, "epoch.pending")
      | true => removed = true
      | false => None
      | let err: String => return err
      end
    end
    if removed then
      match _StorageUtil.sync_directory(dir_fd, dir.path.caps)
      | let err: String => return err
      end
    end
    (epoch_rec, cur_meta, prep_meta)

  fun _check_regular(dir: files.Directory box, name: String): (Bool | String) =>
    match \exhaustive\ _StorageUtil.stat_at(dir, name)
    | let info: files.FileInfo =>
      if _StorageUtil.is_regular(info) then true
      else "checkpoint / storage / invalid " + name + " file"
      end
    | _StatMissing => false
    | _StatError => "checkpoint / storage / stat failed"
    end

  fun _probe(
    dir: files.Directory box,
    dir_fd: _OwnedFD box,
    name: String,
    spec: _CoordinatedSpec)
    : (_ImageMeta | String)
  =>
    let fd =
      match \exhaustive\ _StorageUtil.open_regular_readonly(dir, dir_fd, name)
      | let opened: _OwnedFD => opened
      | let err: String => return err
      end
    let input = _FileImageInput(fd, 4096)
    let result: (_ImageMeta | String) =
      match \exhaustive\ _Image.probe_v2(input, spec.description, spec.role)
      | let found: _ImageMeta => found
      | let problem: _ImageError =>
        _CheckpointError.image("checkpoint / read", problem)
      end
    input.dispose()
    result

  fun _check_open_invariants(
    role: _CoordRole,
    epoch_rec: (_EpochRecord | None),
    cur_meta: (_ImageMeta | None),
    prep_meta: (_ImageMeta | None))
    : (String | None)
  =>
    match \exhaustive\ epoch_rec
    | None =>
      if (cur_meta isnt None) or (prep_meta isnt None) then
        return "checkpoint / storage / incompatible checkpoint format"
      end
      None
    | let ep: _EpochRecord =>
      match cur_meta
      | let cm: _ImageMeta =>
        if cm.commit_epoch > ep.epoch then
          return "checkpoint / storage / incompatible checkpoint epoch"
        end
        match role
        | _CoordConnectorRole =>
          if cm.commit_epoch > ep.min_peer_epoch then
            return "checkpoint / storage / incompatible checkpoint epoch"
          end
        end
      end
      match prep_meta
      | let pm: _ImageMeta =>
        if pm.commit_epoch > ep.epoch then
          return "checkpoint / storage / incompatible checkpoint epoch"
        end
        if not pm.follows(cur_meta) then
          return "checkpoint / storage / invalid prepared file"
        end
      end
      None
    end

class _CoordinatedStore
  let _dir: files.Directory
  let _dir_fd: _OwnedFD
  let _lock: _OwnedFD
  let _spec: _CoordinatedSpec
  var _epoch_rec: (_EpochRecord | None)
  var _cur_meta: (_ImageMeta | None)
  var _prep_meta: (_ImageMeta | None)
  let _hooks: (_CoordStoreHooks | None)
  var _active: (_CoordSnapshot | _CoordRestore | None) = None
  var _closed: Bool = false

  new _create(
    dir: files.Directory,
    dir_fd: _OwnedFD,
    lock: _OwnedFD,
    spec': _CoordinatedSpec,
    epoch_rec: (_EpochRecord | None),
    cur_meta: (_ImageMeta | None),
    prep_meta: (_ImageMeta | None),
    hooks: (_CoordStoreHooks | None))
  =>
    _dir = dir
    _dir_fd = dir_fd
    _lock = lock
    _spec = spec'
    _epoch_rec = epoch_rec
    _cur_meta = cur_meta
    _prep_meta = prep_meta
    _hooks = hooks

  fun spec(): _CoordinatedSpec => _spec
  fun epoch_record(): (_EpochRecord | None) => _epoch_rec
  fun current_meta(): (_ImageMeta | None) => _cur_meta
  fun prepared_meta(): (_ImageMeta | None) => _prep_meta

  fun connector_disk_state(): (_ConnectorDiskState | String) =>
    if _closed then return "checkpoint / storage / store closed" end
    if _active isnt None then return "checkpoint / storage / store busy" end
    if _spec.role isnt _CoordConnectorRole then
      return "checkpoint / storage / wrong worker role"
    end
    _ConnectorDiskState(_epoch_rec, _cur_meta)

  fun listener_disk_state(): (_ListenerDiskState | String) =>
    if _closed then return "checkpoint / storage / store closed" end
    if _active isnt None then return "checkpoint / storage / store busy" end
    if _spec.role isnt _CoordListenerRole then
      return "checkpoint / storage / wrong worker role"
    end
    _ListenerDiskState(_epoch_rec, _cur_meta, _prep_meta)

  fun ref write_epoch(
    cluster_id: _Bytes,
    epoch: U64,
    min_peer_epoch: U64)
    : (String | None)
  =>
    if _closed then return "checkpoint / storage / store closed" end
    if _active isnt None then return "checkpoint / storage / store busy" end
    if _prep_meta isnt None then
      return "checkpoint / storage / prepared checkpoint exists"
    end
    let rec =
      _EpochRecord(
        _spec.role, cluster_id, epoch, min_peer_epoch, _spec.spec_digest)
    if not rec.valid_for(_spec.role, _spec.spec_digest) then
      return "checkpoint / storage / invalid epoch record"
    end
    match _epoch_rec
    | let prev: _EpochRecord =>
      if not _DigestBytes.equal(cluster_id, prev.cluster_id) then
        return "checkpoint / storage / cluster mismatch"
      end
      match \exhaustive\ _spec.role
      | _CoordConnectorRole =>
        if (epoch < prev.epoch) or (min_peer_epoch < prev.min_peer_epoch) or
          ((epoch == prev.epoch) and (min_peer_epoch == prev.min_peer_epoch))
        then
          return "checkpoint / storage / non-monotonic epoch"
        end
      | _CoordListenerRole =>
        if epoch <= prev.epoch then
          return "checkpoint / storage / non-monotonic epoch"
        end
      end
    end
    let encoded =
      match \exhaustive\ _EpochFile.encode(rec)
      | let bytes: _Bytes => bytes
      | let err: String => return err
      end
    match _StorageUtil.write_and_rename(
      _dir, _dir_fd, "epoch.pending", "epoch", encoded)
    | let err: String => return err
    end
    _epoch_rec = rec
    match _StorageUtil.sync_directory(_dir_fd, _dir.path.caps)
    | let err: String => return err
    end
    match _hooks
    | let h: _CoordStoreHooks => h.after_epoch_write()
    end

  fun ref prepare_listener(
    driver: _Driver,
    cp_id: U64,
    position: U64,
    commit_epoch: U64,
    max_entries: USize = 64,
    max_bytes: USize = 262_144)
    : (_CoordSnapshot | _DriverBusy | String)
  =>
    if _closed then return "checkpoint / storage / store closed" end
    if _active isnt None then return "checkpoint / storage / store busy" end
    if _spec.role isnt _CoordListenerRole then
      return "checkpoint / storage / wrong worker role"
    end
    if _prep_meta isnt None then
      return "checkpoint / write / prepared checkpoint already exists"
    end
    let ep =
      match _epoch_rec
      | let rec: _EpochRecord => rec
      else return "checkpoint / write / missing epoch"
      end
    if (position == 0) or (commit_epoch != ep.epoch) then
      return "checkpoint / write / invalid checkpoint metadata"
    end
    match _check_driver_spec(driver, ep.epoch)
    | let err: String => return err
    end
    let meta = _ImageMeta(cp_id, position, commit_epoch, _DigestBytes.zero())
    if not meta.follows(_cur_meta) then
      return "checkpoint / write / invalid checkpoint metadata"
    end
    let prepared =
      match \exhaustive\
        _Checkpoint._prepare_snapshot(
          driver, max_entries, max_bytes where position_override = position)
      | let p: _PreparedSnapshot => p
      | _DriverBusy => return _DriverBusy
      | let err: String => return err
      end
    match _check_driver_position(driver, position)
    | let err: String =>
      prepared.cancel()
      return err
    end
    match \exhaustive\ _start_snapshot(prepared, meta, _CoordSnapPrepare)
    | let op: _CoordSnapshot =>
      _active = op
      op
    | let err: String => err
    end

  fun ref commit_prepared(
    driver: _Driver,
    pause: _DriverPause,
    expected_meta: _ImageMeta)
    : (String | None)
  =>
    if _closed then return "checkpoint / storage / store closed" end
    if _active isnt None then return "checkpoint / storage / store busy" end
    if _spec.role isnt _CoordListenerRole then
      return "checkpoint / storage / wrong worker role"
    end
    let ep =
      match _epoch_rec
      | let rec: _EpochRecord => rec
      else return "checkpoint / write / missing epoch"
      end
    match _prep_meta
    | let pm: _ImageMeta =>
      if not pm.matches(expected_meta) then
        return "checkpoint / write / prepared metadata mismatch"
      end
    else
      return "checkpoint / write / missing prepared checkpoint"
    end
    match _check_driver_spec(driver, ep.epoch)
    | let err: String => return err
    end
    if not driver.is_paused(pause) then
      return "checkpoint / write / driver not paused"
    end
    match _check_driver_position(driver, expected_meta.position)
    | let err: String => return err
    end
    match _StorageUtil.rename_at(_dir_fd, _dir.path.caps, "prepared", "current")
    | let err: String => return err
    end
    _cur_meta = expected_meta
    _prep_meta = None
    match _StorageUtil.sync_directory(_dir_fd, _dir.path.caps)
    | let err: String =>
      driver.unpause(pause)
      return err
    end
    if not driver.unpause(pause) then
      return "checkpoint / write / driver not paused"
    end
    match _hooks
    | let h: _CoordStoreHooks => h.after_commit_rename()
    end

  fun ref discard_prepared(): (String | None) =>
    if _closed then return "checkpoint / storage / store closed" end
    if _active isnt None then return "checkpoint / storage / store busy" end
    if _spec.role isnt _CoordListenerRole then
      return "checkpoint / storage / wrong worker role"
    end
    if _prep_meta is None then
      return "checkpoint / storage / missing prepared file"
    end
    match \exhaustive\ _StorageUtil.remove_regular(_dir, _dir_fd, "prepared")
    | true =>
      _prep_meta = None
      match _StorageUtil.sync_directory(_dir_fd, _dir.path.caps)
      | let err: String => return err
      end
      match _hooks
      | let h: _CoordStoreHooks => h.after_discard_prepared()
      end
    | false => "checkpoint / storage / missing prepared file"
    | let err: String => err
    end

  fun ref commit_connector(
    driver: _Driver,
    held_pause: _DriverPause,
    cp_id: U64,
    commit_epoch: U64,
    peer_digest: _Bytes,
    max_entries: USize = 64,
    max_bytes: USize = 262_144)
    : (_CoordSnapshot | String)
  =>
    if _closed then return "checkpoint / storage / store closed" end
    if _active isnt None then return "checkpoint / storage / store busy" end
    if _spec.role isnt _CoordConnectorRole then
      return "checkpoint / storage / wrong worker role"
    end
    let ep =
      match _epoch_rec
      | let rec: _EpochRecord => rec
      else return "checkpoint / write / missing epoch"
      end
    if (held_pause.position == 0) or (commit_epoch != ep.epoch) or
      (ep.min_peer_epoch != ep.epoch) or (peer_digest.size() != 32)
    then
      return "checkpoint / write / invalid checkpoint metadata"
    end
    match _check_driver_spec(driver, ep.epoch)
    | let err: String => return err
    end
    if not driver.is_paused(held_pause) then
      return "checkpoint / write / driver not paused"
    end
    let meta = _ImageMeta(cp_id, held_pause.position, commit_epoch, peer_digest)
    if not meta.follows(_cur_meta) then
      return "checkpoint / write / invalid checkpoint metadata"
    end
    let prepared =
      match \exhaustive\
        _Checkpoint._prepare_snapshot(
          driver, max_entries, max_bytes where held_pause = held_pause)
      | let p: _PreparedSnapshot => p
      | _DriverBusy =>
        _Unreachable()
        return "checkpoint / write / driver busy"
      | let err: String => return err
      end
    match \exhaustive\ _start_snapshot(prepared, meta, _CoordSnapCommit)
    | let op: _CoordSnapshot =>
      _active = op
      op
    | let err: String => err
    end

  fun ref restore_current(
    active_epoch: U64,
    expected_meta: _ImageMeta,
    expected_digest: (_Bytes | None),
    max_entries: USize = 64,
    max_bytes: USize = 262_144)
    : (_CoordRestore | String)
  =>
    if _closed then return "checkpoint / storage / store closed" end
    if _active isnt None then return "checkpoint / storage / store busy" end
    if _prep_meta isnt None then
      return "checkpoint / read / prepared checkpoint exists"
    end
    match _check_restore_epoch(active_epoch)
    | let err: String => return err
    end
    match \exhaustive\ _spec.role
    | _CoordConnectorRole =>
      if expected_digest isnt None then
        return "checkpoint / read / invalid digest"
      end
    | _CoordListenerRole =>
      match expected_digest
      | let d: _Bytes if d.size() == 32 => None
      else return "checkpoint / read / invalid digest"
      end
    end
    match _cur_meta
    | let cm: _ImageMeta =>
      if not cm.matches(expected_meta) then
        return "checkpoint / read / checkpoint metadata mismatch"
      end
    else
      return "checkpoint / read / missing checkpoint"
    end
    _open_restore(
      _CoordRestoreCurrent,
      active_epoch,
      expected_meta,
      expected_digest,
      max_entries,
      max_bytes)

  fun ref roll_forward_prepared(
    active_epoch: U64,
    expected_meta: _ImageMeta,
    expected_digest: _Bytes,
    max_entries: USize = 64,
    max_bytes: USize = 262_144)
    : (_CoordRestore | String)
  =>
    if _closed then return "checkpoint / storage / store closed" end
    if _active isnt None then return "checkpoint / storage / store busy" end
    if _spec.role isnt _CoordListenerRole then
      return "checkpoint / storage / wrong worker role"
    end
    match _check_restore_epoch(active_epoch)
    | let err: String => return err
    end
    if expected_digest.size() != 32 then
      return "checkpoint / read / invalid digest"
    end
    match _prep_meta
    | let pm: _ImageMeta =>
      if not pm.matches(expected_meta) then
        return "checkpoint / read / checkpoint metadata mismatch"
      end
    else
      return "checkpoint / read / missing prepared checkpoint"
    end
    _open_restore(
      _CoordRestoreRollForward,
      active_epoch,
      expected_meta,
      expected_digest,
      max_entries,
      max_bytes)

  fun ref dispose() =>
    if _closed then return end
    match \exhaustive\ _active
    | let s: _CoordSnapshot => s.abort()
    | let r: _CoordRestore => r.abort()
    | None => None
    end
    _closed = true
    _lock.dispose()
    _dir_fd.dispose()
    _dir.dispose()

  fun _check_restore_epoch(active_epoch: U64): (String | None) =>
    match _epoch_rec
    | let ep: _EpochRecord =>
      if active_epoch <= ep.epoch then
        return "checkpoint / read / invalid epoch"
      end
      None
    else
      "checkpoint / read / invalid epoch"
    end

  fun _check_driver_position(
    driver: _Driver box,
    position: U64)
    : (String | None)
  =>
    if _spec.one_per_frame then
      if position != driver.original_frame() then
        return "checkpoint / write / position mismatch"
      end
    elseif position < driver.original_frame() then
      return "checkpoint / write / position behind driver"
    end
    None

  fun _check_driver_spec(
    driver: _Driver box,
    expected_epoch: U64)
    : (String | None)
  =>
    match driver._checkpoint_binding()
    | let binding: _CheckpointBinding box =>
      if binding.description != _spec.description then
        return "checkpoint / write / incompatible checkpoint description"
      end
      match binding.epoch
      | let ep: U64 if ep == expected_epoch => None
      else "checkpoint / write / incompatible checkpoint epoch"
      end
    else
      "checkpoint / write / missing checkpoint binding"
    end

  fun ref _start_snapshot(
    prepared: _PreparedSnapshot,
    meta: _ImageMeta,
    mode: _CoordSnapMode)
    : (_CoordSnapshot | String)
  =>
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
      match \exhaustive\
        prepared._start_v2(
          output,
          meta.cp_id,
          meta.commit_epoch,
          meta.peer_digest,
          _spec.role
          where auto_unpause = false)
      | let started: _Snapshot => started
      | let err: String =>
        output.dispose()
        _remove_pending()
        return err
      end
    _CoordSnapshot._create(this, snap, output, meta, mode, _hooks)

  fun ref _open_restore(
    mode: _CoordRestoreMode,
    active_epoch: U64,
    expected_meta: _ImageMeta,
    expected_digest: (_Bytes | None),
    max_entries: USize,
    max_bytes: USize)
    : (_CoordRestore | String)
  =>
    if (max_entries == 0) or (max_bytes == 0) then
      return "checkpoint / read / invalid budget"
    end
    let filename: String =
      match \exhaustive\ mode
      | _CoordRestoreCurrent => "current"
      | _CoordRestoreRollForward => "prepared"
      end
    let fd =
      match \exhaustive\
        _StorageUtil.open_regular_readonly(_dir, _dir_fd, filename)
      | let opened: _OwnedFD => opened
      | let err: String => return err
      end
    let input = _FileImageInput(fd)
    let rest =
      match \exhaustive\
        _Checkpoint.restore_v2(
          _spec,
          input,
          active_epoch,
          expected_meta,
          expected_digest,
          max_entries,
          max_bytes)
      | let started: _Restore => started
      | let err: String =>
        input.dispose()
        return err
      end
    let op =
      _CoordRestore._create(this, rest, input, expected_meta, mode, _hooks)
    _active = op
    op

  fun ref _rename_pending(
    mode: _CoordSnapMode,
    meta: _ImageMeta)
    : (String | None)
  =>
    if _closed then return "checkpoint / storage / store closed" end
    let dest: String =
      match \exhaustive\ mode
      | _CoordSnapPrepare => "prepared"
      | _CoordSnapCommit => "current"
      end
    match _StorageUtil.rename_at(_dir_fd, _dir.path.caps, "pending", dest)
    | let err: String => return err
    end
    match \exhaustive\ mode
    | _CoordSnapPrepare => _prep_meta = meta
    | _CoordSnapCommit => _cur_meta = meta
    end
    None

  fun ref _rename_prepared_to_current(meta: _ImageMeta): (String | None) =>
    if _closed then return "checkpoint / storage / store closed" end
    match _StorageUtil.rename_at(_dir_fd, _dir.path.caps, "prepared", "current")
    | let err: String => return err
    end
    _cur_meta = meta
    _prep_meta = None
    None

  fun ref _remove_pending() =>
    if not _closed then
      _StorageUtil.remove_regular(_dir, _dir_fd, "pending")
    end

  fun ref _sync_dir(): (String | None) =>
    if _closed then return "checkpoint / storage / store closed" end
    _StorageUtil.sync_directory(_dir_fd, _dir.path.caps)

  fun ref _clear_active(op: (_CoordSnapshot | _CoordRestore)) =>
    match (_active, op)
    | (let a: _CoordSnapshot, let b: _CoordSnapshot) =>
      if a is b then _active = None end
    | (let a: _CoordRestore, let b: _CoordRestore) =>
      if a is b then _active = None end
    end

primitive _CoordSnapPrepare
primitive _CoordSnapCommit

type _CoordSnapMode is (_CoordSnapPrepare | _CoordSnapCommit)

primitive _CoordRestoreCurrent
primitive _CoordRestoreRollForward

type _CoordRestoreMode is (_CoordRestoreCurrent | _CoordRestoreRollForward)

class _CoordSnapWorking
  let store: _CoordinatedStore
  let snap: _Snapshot
  let output: _FileImageOutput
  let mode: _CoordSnapMode
  let hooks: (_CoordStoreHooks | None)

  new create(
    store': _CoordinatedStore,
    snap': _Snapshot,
    output': _FileImageOutput,
    mode': _CoordSnapMode,
    hooks': (_CoordStoreHooks | None))
  =>
    store = store'
    snap = snap'
    output = output'
    mode = mode'
    hooks = hooks'

class _CoordSnapPublishing
  let store: _CoordinatedStore
  let snap: _Snapshot
  let output: _FileImageOutput
  let mode: _CoordSnapMode
  let hooks: (_CoordStoreHooks | None)
  var renamed: Bool = false

  new create(
    store': _CoordinatedStore,
    snap': _Snapshot,
    output': _FileImageOutput,
    mode': _CoordSnapMode,
    hooks': (_CoordStoreHooks | None))
  =>
    store = store'
    snap = snap'
    output = output'
    mode = mode'
    hooks = hooks'

primitive _CoordSnapDone
primitive _CoordSnapAborted

class val _CoordSnapFailed
  let reason: String

  new val create(reason': String) => reason = reason'

type _CoordSnapState is
  ( _CoordSnapWorking
  | _CoordSnapPublishing
  | _CoordSnapDone
  | _CoordSnapAborted
  | _CoordSnapFailed )

class _CoordSnapshot
  let _meta: _ImageMeta
  var _digest: (_Bytes | None) = None
  var _pause: (_DriverPause | None) = None
  var _state: _CoordSnapState

  new _create(
    store: _CoordinatedStore,
    snap: _Snapshot,
    output: _FileImageOutput,
    meta': _ImageMeta,
    mode: _CoordSnapMode,
    hooks: (_CoordStoreHooks | None))
  =>
    _meta = meta'
    _state = _CoordSnapWorking(store, snap, output, mode, hooks)

  fun meta(): _ImageMeta => _meta
  fun position(): U64 => _meta.position
  fun digest(): (_Bytes | None) => _digest
  fun pause(): (_DriverPause | None) => _pause

  fun ref step(): (_StepProgress | _StepDone | String) =>
    let work =
      match \exhaustive\ _state
      | let active: _CoordSnapWorking => active
      | let _: _CoordSnapPublishing =>
        return "checkpoint / write / snapshot publish in progress"
      | _CoordSnapDone =>
        return "checkpoint / write / snapshot already finished"
      | _CoordSnapAborted => return "checkpoint / write / snapshot aborted"
      | let failed: _CoordSnapFailed => return failed.reason
      end
    match \exhaustive\ work.snap.step()
    | _StepProgress => _StepProgress
    | let err: String =>
      work.snap.abort()
      work.output.dispose()
      work.store._remove_pending()
      work.store._clear_active(this)
      _state = _CoordSnapFailed(err)
      err
    | _StepDone =>
      let pub =
        _CoordSnapPublishing(
          work.store, work.snap, work.output, work.mode, work.hooks)
      _state = pub
      _publish(pub)
    end

  fun ref abort() =>
    match \exhaustive\ _state
    | let work: _CoordSnapWorking =>
      _state = _CoordSnapAborted
      work.snap.abort()
      work.output.dispose()
      work.store._remove_pending()
      work.store._clear_active(this)
    | let pub: _CoordSnapPublishing =>
      _state = _CoordSnapAborted
      pub.snap.abort()
      pub.output.dispose()
      if not pub.renamed then pub.store._remove_pending() end
      pub.store._clear_active(this)
    | _CoordSnapDone | _CoordSnapAborted | let _: _CoordSnapFailed => None
    end

  fun ref _publish(pub: _CoordSnapPublishing): (_StepDone | String) =>
    match pub.output.flush()
    | let err: String => return _fail_pre_rename(pub, err)
    end
    match pub.hooks
    | let h: _CoordStoreHooks =>
      match h.after_write()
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
    match pub.hooks
    | let h: _CoordStoreHooks =>
      match h.after_sync()
      | let err: String => return _fail_pre_rename(pub, err)
      end
      match _check_publishing(pub)
      | let err: String => return err
      end
    end
    match pub.snap._check_finished_paused()
    | let err: String => return _fail_pre_rename(pub, err)
    end
    match pub.store._rename_pending(pub.mode, _meta)
    | let err: String => return _fail_pre_rename(pub, err)
    end
    pub.renamed = true
    match pub.hooks
    | let h: _CoordStoreHooks =>
      match h.after_rename()
      | let err: String => return _fail_post_rename(pub, err)
      end
      match _check_publishing(pub)
      | let err: String => return err
      end
    end
    match pub.store._sync_dir()
    | let err: String => return _fail_post_rename(pub, err)
    end
    match \exhaustive\ pub.mode
    | _CoordSnapCommit =>
      match pub.snap._release_pause()
      | let err: String => return _fail_post_rename(pub, err)
      end
    | _CoordSnapPrepare =>
      match pub.snap._check_finished_paused()
      | let err: String => return _fail_post_rename(pub, err)
      end
    end
    match pub.hooks
    | let h: _CoordStoreHooks =>
      match h.after_publish()
      | let err: String => return _fail_post_rename(pub, err)
      end
      match _check_publishing(pub)
      | let err: String => return err
      end
    end
    match \exhaustive\ pub.mode
    | _CoordSnapPrepare =>
      match pub.snap._take_pause()
      | let token: _DriverPause => _pause = token
      else
        return _fail_post_rename(pub, "checkpoint / write / driver not paused")
      end
    | _CoordSnapCommit => None
    end
    _digest = pub.snap.digest()
    pub.store._clear_active(this)
    _state = _CoordSnapDone
    _StepDone

  fun _check_publishing(pub: _CoordSnapPublishing box): (String | None) =>
    match \exhaustive\ _state
    | let current: _CoordSnapPublishing box =>
      if current is pub then return None end
      _Unreachable()
      "checkpoint / write / invalid snapshot state"
    | let _: _CoordSnapWorking box =>
      _Unreachable()
      "checkpoint / write / invalid snapshot state"
    | _CoordSnapDone => "checkpoint / write / snapshot already finished"
    | _CoordSnapAborted => "checkpoint / write / snapshot aborted"
    | let failed: _CoordSnapFailed => failed.reason
    end

  fun ref _fail_pre_rename(pub: _CoordSnapPublishing, reason: String): String =>
    match _check_publishing(pub)
    | let err: String => return err
    end
    pub.snap.abort()
    pub.output.dispose()
    pub.store._remove_pending()
    pub.store._clear_active(this)
    _state = _CoordSnapFailed(reason)
    reason

  fun ref _fail_post_rename(
    pub: _CoordSnapPublishing,
    reason: String)
    : String
  =>
    match _check_publishing(pub)
    | let err: String => return err
    end
    pub.snap.abort()
    pub.store._clear_active(this)
    _state = _CoordSnapFailed(reason)
    reason

class _CoordRestoreLoading
  let store: _CoordinatedStore
  let restore: _Restore
  let input: _FileImageInput
  let expected_meta: _ImageMeta
  let mode: _CoordRestoreMode
  let hooks: (_CoordStoreHooks | None)

  new create(
    store': _CoordinatedStore,
    restore': _Restore,
    input': _FileImageInput,
    expected_meta': _ImageMeta,
    mode': _CoordRestoreMode,
    hooks': (_CoordStoreHooks | None))
  =>
    store = store'
    restore = restore'
    input = input'
    expected_meta = expected_meta'
    mode = mode'
    hooks = hooks'

class _CoordRestoreFinalizing
  let store: _CoordinatedStore
  let expected_meta: _ImageMeta
  let hooks: (_CoordStoreHooks | None)

  new create(
    store': _CoordinatedStore,
    expected_meta': _ImageMeta,
    hooks': (_CoordStoreHooks | None))
  =>
    store = store'
    expected_meta = expected_meta'
    hooks = hooks'

primitive _CoordRestoreDone
primitive _CoordRestoreAborted

class val _CoordRestoreFailed
  let reason: String

  new val create(reason': String) => reason = reason'

type _CoordRestoreState is
  ( _CoordRestoreLoading
  | _CoordRestoreFinalizing
  | _CoordRestoreDone
  | _CoordRestoreAborted
  | _CoordRestoreFailed )

class _CoordRestore
  var _meta: (_ImageMeta | None) = None
  var _digest: (_Bytes | None) = None
  var _state: _CoordRestoreState

  new _create(
    store: _CoordinatedStore,
    restore: _Restore,
    input: _FileImageInput,
    expected_meta: _ImageMeta,
    mode: _CoordRestoreMode,
    hooks: (_CoordStoreHooks | None))
  =>
    _state =
      _CoordRestoreLoading(store, restore, input, expected_meta, mode, hooks)

  fun meta(): (_ImageMeta | None) => _meta
  fun digest(): (_Bytes | None) => _digest

  fun ref step(): (_StepProgress | _Driver iso^ | String) =>
    let work =
      match \exhaustive\ _state
      | let active: _CoordRestoreLoading => active
      | let _: _CoordRestoreFinalizing =>
        return "checkpoint / read / restore finalizing"
      | _CoordRestoreDone =>
        return "checkpoint / read / restore already finished"
      | _CoordRestoreAborted => return "checkpoint / read / restore aborted"
      | let failed: _CoordRestoreFailed => return failed.reason
      end
    match \exhaustive\ work.restore.step()
    | _StepProgress => _StepProgress
    | let driver: _Driver iso =>
      work.input.dispose()
      let found_meta = work.restore.meta()
      let found_digest = work.restore.digest()
      match \exhaustive\ work.mode
      | _CoordRestoreCurrent =>
        work.store._clear_active(this)
        _meta = found_meta
        _digest = found_digest
        _state = _CoordRestoreDone
        consume driver
      | _CoordRestoreRollForward =>
        let fin =
          _CoordRestoreFinalizing(work.store, work.expected_meta, work.hooks)
        _state = fin
        match \exhaustive\ _finalize_roll_forward(fin)
        | let err: String => err
        | None =>
          _meta = found_meta
          _digest = found_digest
          _state = _CoordRestoreDone
          consume driver
        end
      end
    | let err: String =>
      work.input.dispose()
      work.store._clear_active(this)
      _state = _CoordRestoreFailed(err)
      err
    end

  fun ref _finalize_roll_forward(fin: _CoordRestoreFinalizing)
    : (String | None)
  =>
    match fin.hooks
    | let h: _CoordStoreHooks =>
      match h.before_rollforward_rename()
      | let err: String => return _fail_finalizing(fin, err)
      end
      match _check_finalizing(fin)
      | let err: String => return err
      end
    end
    match fin.store._rename_prepared_to_current(fin.expected_meta)
    | let err: String => return _fail_finalizing(fin, err)
    end
    match fin.store._sync_dir()
    | let err: String => return _fail_finalizing(fin, err)
    end
    match fin.hooks
    | let h: _CoordStoreHooks =>
      match h.after_rollforward_rename()
      | let err: String => return _fail_finalizing(fin, err)
      end
      match _check_finalizing(fin)
      | let err: String => return err
      end
    end
    fin.store._clear_active(this)
    None

  fun _check_finalizing(fin: _CoordRestoreFinalizing box): (String | None) =>
    match \exhaustive\ _state
    | let current: _CoordRestoreFinalizing box =>
      if current is fin then return None end
      _Unreachable()
      "checkpoint / read / invalid restore state"
    | let _: _CoordRestoreLoading box =>
      _Unreachable()
      "checkpoint / read / invalid restore state"
    | _CoordRestoreDone => "checkpoint / read / restore already finished"
    | _CoordRestoreAborted => "checkpoint / read / restore aborted"
    | let failed: _CoordRestoreFailed => failed.reason
    end

  fun ref _fail_finalizing(
    fin: _CoordRestoreFinalizing,
    reason: String)
    : String
  =>
    match _check_finalizing(fin)
    | let err: String => return err
    end
    fin.store._clear_active(this)
    _state = _CoordRestoreFailed(reason)
    reason

  fun ref abort() =>
    match \exhaustive\ _state
    | let work: _CoordRestoreLoading =>
      _state = _CoordRestoreAborted
      work.restore.abort()
      work.input.dispose()
      work.store._clear_active(this)
    | let fin: _CoordRestoreFinalizing =>
      _state = _CoordRestoreAborted
      fin.store._clear_active(this)
    | _CoordRestoreDone | _CoordRestoreAborted | let _: _CoordRestoreFailed =>
      None
    end
