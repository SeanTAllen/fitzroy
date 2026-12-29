use files = "files"

class val _Archived
  let image: _VerifiedCheckpoint
  let saved: Bool

  new val create(image': _VerifiedCheckpoint, saved': Bool) =>
    image = image'
    saved = saved'

primitive _OpenArchive
  fun apply(
    root: files.FilePath,
    incoming: String,
    spec: _CheckpointSpec,
    ops: (_LedgerOps | None) = None)
    : (_Archive | String)
  =>
    if not _ArchiveLeaf.valid(incoming) then return "archive / invalid leaf" end
    (let dir, let fd) =
      match \exhaustive\ _StorageUtil.reserve(root)
      | (let d: files.Directory, let f: _OwnedFD) => (d, f)
      | _StoreLocked => return "archive / busy"
      | let err: String => return err
      end
    let io = _LedgerIO(ops)
    let latest =
      try _ArchiveInventory.latest(dir, fd, io)?
      else
        dir.dispose()
        fd.dispose()
        return "archive / invalid inventory"
      end
    dir.dispose()
    _Archive(root, fd, incoming, spec, latest, io)

// The archive lock covers the complete scan, both restores and publication.
// Each restore takes its own worker lock within the selected directory.
class _Archive
  let _root: files.FilePath
  let _fd: _OwnedFD
  let _incoming: String
  let _spec: _CheckpointSpec
  let _latest: (_Generation | None)
  let _io: _LedgerIO
  var _checking: (_Generation | None)
  var _work: (_Verification | None) = None

  new create(
    root: files.FilePath,
    fd: _OwnedFD,
    incoming: String,
    spec: _CheckpointSpec,
    latest: (_Generation | None),
    io: _LedgerIO)
  =>
    _root = root
    _fd = fd
    _incoming = incoming
    _spec = spec
    _latest = latest
    _io = io
    _checking = latest

  fun ref step(): (_StepProgress | _Archived | String) =>
    if _fd.fd() < 0 then return "archive / closed" end
    let result = _advance()
    if result is _StepProgress then return _StepProgress end
    if (not _fd.close_checked()) or _io.fail("archive-close") then
      return "archive / close failed, check publication"
    end
    result

  fun ref _advance(): (_StepProgress | _Archived | String) =>
    let work =
      match _work
      | let active: _Verification => active
      else
        (let leaf, let scope) =
          match _checking
          | let prior: _Generation => (prior.name, "latest-")
          else (_incoming, "incoming-")
          end
        let path =
          try files.FilePath.from(_root, leaf, _root.caps)?
          else return "archive / invalid path"
          end
        match _ArchiveInventory.prepare(path, _io.scoped(scope))
        | let err: String => return err
        end
        match \exhaustive\ _OpenVerification(path, _spec)
        | let err: String => return err
        | let active: _Verification =>
          _work = active
          active
        end
      end
    match \exhaustive\ work.step()
    | _StepProgress => _StepProgress
    | let err: String => err
    | let image: _VerifiedCheckpoint =>
      _work = None
      let generation = _Generation(image)
      match _checking
      | let prior: _Generation =>
        if generation.name != prior.name then
          return "archive / generation mismatch"
        end
        _checking = None
        _StepProgress
      else
        _publish(generation, image)
      end
    end

  fun ref _publish(generation: _Generation, image: _VerifiedCheckpoint)
    : (_Archived | String)
  =>
    var save = true
    match _latest
    | let prior: _Generation =>
      save = generation.name != prior.name
      if save and (not generation.follows(prior)) then
        return "archive / conflicting checkpoint"
      end
    end
    if save then
      if _io.fail("rename") then return "archive / rename failed" end
      match _StorageUtil.rename_at(_fd, _root.caps, _incoming, generation.name)
      | let err: String => return err
      end
    end
    if _io.fail("parent-sync") or
      (_StorageUtil.sync_directory(_fd, _root.caps) isnt None)
    then
      return "archive / directory sync failed, check publication"
    end
    _Archived(image, save)

actor _ArchiveCommand
  let _env: Env
  let _label: String
  var _work: (_Archive | None) = None

  new create(
    env: Env,
    name: String,
    app: Application[Replayable],
    archive: files.FilePath,
    revision: String,
    incoming: String)
  =>
    _env = env
    _label = app._label(name)
    if revision.size() == 0 then
      _PairCommand.report(env, _label, "archive / empty revision")
      return
    end
    match \exhaustive\ app._checkpoint_spec(name, revision)
    | let problem: String =>
      _PairCommand.report(env, _label, "config / " + problem)
    | let spec: _CheckpointSpec =>
      match \exhaustive\ _OpenArchive(archive, incoming, spec)
      | let op: _Archive =>
        _work = op
        _step()
      | let problem: String => _PairCommand.report(env, _label, problem)
      end
    end

  be _step() =>
    match _work
    | let active: _Archive =>
      match \exhaustive\ active.step()
      | _StepProgress =>
        _step()
        return
      | let err: String => _PairCommand.report(_env, _label, err)
      | let done: _Archived =>
        let action = if done.saved then "saved" else "unchanged" end
        _CheckpointReport(_env, _label, done.image.line(action))
      end
      _work = None
    end
