use files = "files"

class val _VerifiedCheckpoint
  let position: U64
  let finalized: Bool
  let digest: _Bytes

  new val create(position': U64, finalized': Bool, digest': _Bytes) =>
    position = position'
    finalized = finalized'
    digest = digest'

  fun line(action: String = "checkpoint"): String =>
    let marker = if finalized then "finalized" else "no-marker" end
    action + " " + position.string() + " " + marker + " " +
      _ReceiverHex(digest) + "\n"

primitive _OpenVerification
  fun apply(
    path: files.FilePath,
    spec: _CheckpointSpec,
    max_entries: USize = 64,
    max_bytes: USize = 262_144)
    : (_Verification | String)
  =>
    (let dir, let fd, let lock) =
      match \exhaustive\
        _StorageUtil.open_dir_validated(path where create_lock = false)
      | (let d: files.Directory, let f: _OwnedFD, let l: _OwnedFD) => (d, f, l)
      | _StoreLocked => return "checkpoint / storage / store locked"
      | let err: String => return err
      end
    let result = _open(dir, fd)
    dir.dispose()
    fd.dispose()
    let file =
      match \exhaustive\ result
      | let opened: _OwnedFD => opened
      | let problem: String =>
        lock.dispose()
        return problem
      end
    let input = _FileImageInput(file)
    match \exhaustive\ _Checkpoint.restore(spec, input, max_entries, max_bytes)
    | let restore: _Restore => _Verification(restore, file, lock)
    | let reason: String =>
      input.dispose()
      lock.dispose()
      reason
    end

  fun _open(dir: files.Directory, fd: _OwnedFD): (_OwnedFD | String) =>
    match _Storage.check_current(dir)
    | let problem: String => return problem
    end
    _StorageUtil.open_regular_readonly(dir, fd, "current")

// Keep the lock through the last decode and EOF check. Release it before
// reporting the result, even when the output pipe blocks.
class _Verification
  let _restore: _Restore
  let _file: _OwnedFD
  let _lock: _OwnedFD

  new create(restore: _Restore, file: _OwnedFD, lock: _OwnedFD) =>
    _restore = restore
    _file = file
    _lock = lock

  fun ref step(): (_StepProgress | _VerifiedCheckpoint | String) =>
    match \exhaustive\ _restore.step()
    | _StepProgress => _StepProgress
    | let problem: String =>
      _file.dispose()
      _lock.dispose()
      problem
    | let restored: _Driver iso =>
      let closed = _file.close_checked()
      if (not _lock.close_checked()) or (not closed) then
        return "checkpoint / storage / close failed"
      end
      let driver: _Driver = consume restored
      let finalized =
        match driver.windows()
        | let window: _FinalWindow => window.finalized()
        else false
        end
      match _restore.digest()
      | let digest: _Bytes =>
        _VerifiedCheckpoint(driver.completed(), finalized, digest)
      else "checkpoint / read / missing digest"
      end
    end

actor _VerifyCommand
  let _env: Env
  let _label: String
  var _work: (_Verification | None) = None

  new create(
    env: Env,
    name: String,
    app: Application[Replayable],
    checkpoint: CheckpointConfig)
  =>
    _env = env
    _label = app._label(name)
    let spec =
      match \exhaustive\ app._checkpoint_spec(name, checkpoint._revision())
      | let config: _CheckpointSpec => config
      | let problem: String =>
        _PairCommand.report(env, _label, "config / " + problem)
        return
      end
    match \exhaustive\ _OpenVerification(checkpoint._directory(), spec)
    | let check: _Verification =>
      _work = check
      _step()
    | let reason: String => _PairCommand.report(env, _label, reason)
    end

  be _step() =>
    match _work
    | let check: _Verification =>
      match \exhaustive\ check.step()
      | _StepProgress =>
        _step()
        return
      | let problem: String => _PairCommand.report(_env, _label, problem)
      | let saved: _VerifiedCheckpoint =>
        _CheckpointReport(_env, _label, saved.line())
      end
      _work = None
    end

primitive _CheckpointReport
  fun apply(env: Env, label: String, line: String) =>
    let out: _ReceiverStdout =
      try _CommandStdout(env.root, "worker")?
      else
        _PairCommand.report(env, label, "worker / stdout / open failed")
        return
      end
    let result = out.write([line])
    _PairCommand.report(env, label, out.finish(result))
