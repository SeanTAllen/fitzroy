use files = "files"

class _SessionRestoring
  let restore: _StoreRestore

  new create(restore': _StoreRestore) =>
    restore = restore'

class _SessionReady
  let driver: _Driver
  let last_saved: U64

  new create(driver': _Driver, last_saved': U64) =>
    driver = driver'
    last_saved = last_saved'

class _SessionCheckpointing
  let driver: _Driver
  let last_saved: U64
  let snap: _StoreSnapshot

  new create(driver': _Driver, last_saved': U64, snap': _StoreSnapshot) =>
    driver = driver'
    last_saved = last_saved'
    snap = snap'

primitive _SessionDisposed

type _SessionState is
  ( _SessionRestoring
  | _SessionReady
  | _SessionCheckpointing
  | _SessionDisposed )

primitive _OpenReplaySession
  fun apply(
    dir: files.FilePath,
    spec: _CheckpointSpec,
    every_frames: U64,
    max_entries: USize = 64,
    max_bytes: USize = 262_144,
    ops: (_StoreOps iso | None) = None)
    : (_ReplaySession iso^ | String)
  =>
    let local_ops: (_StoreOps iso | None) = consume ops
    recover
      let store =
        match \exhaustive\ _Storage.open(dir)
        | let opened: _CheckpointStore => opened
        | _StoreLocked => return "checkpoint / storage / store locked"
        | let err: String => return err
        end
      let state: _SessionState =
        match \exhaustive\ store.restore(spec, max_entries, max_bytes)
        | let op: _StoreRestore => _SessionRestoring(op)
        | _NoCheckpoint => _SessionReady(spec.bind(), 0)
        | let err: String =>
          store.dispose()
          return err
        end
      let hooks: (_StoreOps | None) =
        match \exhaustive\ consume local_ops
        | let h: _StoreOps iso => consume h
        | None => None
        end
      _ReplaySession._create(
        store,
        spec.stream_id,
        every_frames,
        max_entries,
        max_bytes,
        hooks,
        state)
    end

class _ReplaySession
  let _store: _CheckpointStore
  let _stream_id: String
  let _every_frames: U64
  let _max_entries: USize
  let _max_bytes: USize
  let _ops: (_StoreOps | None)
  var _state: _SessionState

  new _create(
    store: _CheckpointStore,
    stream_id': String,
    every_frames': U64,
    max_entries: USize,
    max_bytes: USize,
    ops: (_StoreOps | None),
    state: _SessionState)
  =>
    _store = store
    _stream_id = stream_id'
    _every_frames = every_frames'
    _max_entries = max_entries
    _max_bytes = max_bytes
    _ops = ops
    _state = state

  fun stream_id(): String => _stream_id

  fun key_counts(): (Array[USize] val | _CountsUnavailable) =>
    match \exhaustive\ _state
    | let ready: _SessionReady box => ready.driver.key_counts()
    | let cp: _SessionCheckpointing box => cp.driver.key_counts()
    | let _: _SessionRestoring box | _SessionDisposed => _CountsUnavailable
    end

  fun needs_restore(): Bool =>
    match \exhaustive\ _state
    | let _: _SessionRestoring box => true
    | let _: _SessionReady box
    | let _: _SessionCheckpointing box
    | _SessionDisposed => false
    end

  fun completed(): U64 =>
    match \exhaustive\ _state
    | let ready: _SessionReady box => ready.driver.completed()
    | let cp: _SessionCheckpointing box => cp.driver.completed()
    | let _: _SessionRestoring box | _SessionDisposed =>
      _Unreachable()
      0
    end

  fun should_checkpoint(): Bool =>
    match \exhaustive\ _state
    | let ready: _SessionReady box =>
      let done = ready.driver.completed()
      ready.driver.idle() and (done > ready.last_saved) and
        ((done - ready.last_saved) >= _every_frames)
    | let _: _SessionRestoring box
    | let _: _SessionCheckpointing box
    | _SessionDisposed => false
    end

  fun has_unsaved_work(): Bool =>
    match \exhaustive\ _state
    | let ready: _SessionReady box =>
      ready.driver.completed() > ready.last_saved
    | let _: _SessionRestoring box
    | let _: _SessionCheckpointing box
    | _SessionDisposed => false
    end

  fun driver_pending(): Bool =>
    match \exhaustive\ _state
    | let ready: _SessionReady box => ready.driver.pending()
    | let _: _SessionRestoring box
    | let _: _SessionCheckpointing box
    | _SessionDisposed => false
    end

  fun ref flush_windows(): Bool =>
    match _state
    | let ready: _SessionReady => ready.driver.flush_windows()
    else false
    end

  fun ref driver_start(payload: Array[U8] val): _Action =>
    match \exhaustive\ _state
    | let ready: _SessionReady =>
      if ready.driver.finalized() then "input / stream already ended"
      else ready.driver.start(payload)
      end
    | let _: _SessionRestoring
    | let _: _SessionCheckpointing
    | _SessionDisposed =>
      _Unreachable()
      "input / invalid driver state"
    end

  fun ref driver_resume(): _Action =>
    match \exhaustive\ _state
    | let ready: _SessionReady => ready.driver.resume()
    | let _: _SessionRestoring
    | let _: _SessionCheckpointing
    | _SessionDisposed =>
      _Unreachable()
      "input / invalid driver state"
    end

  fun ref driver_written(): Bool =>
    match \exhaustive\ _state
    | let ready: _SessionReady => ready.driver.written()
    | let _: _SessionRestoring
    | let _: _SessionCheckpointing
    | _SessionDisposed => false
    end

  fun ref driver_close(): (String | None) =>
    match \exhaustive\ _state
    | let ready: _SessionReady => ready.driver.close()
    | let _: _SessionRestoring
    | let _: _SessionCheckpointing
    | _SessionDisposed =>
      _Unreachable()
      "input / invalid driver state"
    end

  fun ref step_restore(): (_StepProgress | U64 | String) =>
    match \exhaustive\ _state
    | let restoring: _SessionRestoring =>
      match \exhaustive\ restoring.restore.step()
      | _StepProgress => _StepProgress
      | let d: _Driver iso =>
        let pos = d.completed()
        _state = _SessionReady(consume d, pos)
        pos
      | let err: String =>
        dispose()
        err
      end
    | let _: _SessionReady
    | let _: _SessionCheckpointing
    | _SessionDisposed =>
      _Unreachable()
      dispose()
      "checkpoint / read / invalid restore state"
    end

  fun ref start_checkpoint(): (_DriverBusy | String | None) =>
    match \exhaustive\ _state
    | let ready: _SessionReady =>
      match \exhaustive\
        _store.snapshot(ready.driver, _max_entries, _max_bytes, _ops)
      | let snap: _StoreSnapshot =>
        _state = _SessionCheckpointing(ready.driver, ready.last_saved, snap)
        None
      | _DriverBusy => _DriverBusy
      | let err: String => err
      end
    | let _: _SessionRestoring
    | let _: _SessionCheckpointing
    | _SessionDisposed =>
      _Unreachable()
      "checkpoint / write / invalid checkpoint state"
    end

  fun ref step_checkpoint(): (_StepProgress | U64 | String) =>
    match \exhaustive\ _state
    | let cp: _SessionCheckpointing =>
      match \exhaustive\ cp.snap.step()
      | _StepProgress => _StepProgress
      | _StepDone =>
        let pos = cp.snap.position()
        _state = _SessionReady(cp.driver, pos)
        pos
      | let err: String =>
        _state = _SessionReady(cp.driver, cp.last_saved)
        err
      end
    | let _: _SessionRestoring
    | let _: _SessionReady
    | _SessionDisposed =>
      _Unreachable()
      "checkpoint / write / invalid checkpoint state"
    end

  fun ref dispose() =>
    match \exhaustive\ _state
    | let restoring: _SessionRestoring => restoring.restore.abort()
    | let checkpointing: _SessionCheckpointing => checkpointing.snap.abort()
    | let _: _SessionReady | _SessionDisposed => None
    end
    _state = _SessionDisposed
    _store.dispose()
