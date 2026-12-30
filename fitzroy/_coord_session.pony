use files = "files"

class val _ConnPlanReady
  let plan: _RecoveryPlan

  new val create(plan': _RecoveryPlan) => plan = plan'

class val _ConnPlanRestoring
  let plan: _RecoveryPlan

  new val create(plan': _RecoveryPlan) => plan = plan'

class val _ListRecoveryReady
  let target_cp_id: U64
  let target_pos: U64

  new val create(target_cp_id': U64, target_pos': U64) =>
    target_cp_id = target_cp_id'
    target_pos = target_pos'

class val _ListRecoveryRestoring
  let target_cp_id: U64
  let target_pos: U64

  new val create(target_cp_id': U64, target_pos': U64) =>
    target_cp_id = target_cp_id'
    target_pos = target_pos'

primitive _ConnOpened

class _ConnRestoring
  let plan: _RecoveryPlan
  let restore: _CoordRestore
  let target_cp_id: U64
  let target_pos: U64

  new create(
    plan': _RecoveryPlan,
    restore': _CoordRestore,
    target_cp_id': U64,
    target_pos': U64)
  =>
    plan = plan'
    restore = restore'
    target_cp_id = target_cp_id'
    target_pos = target_pos'

class _ConnPreparedPlan
  let plan: _RecoveryPlan
  let driver: _Driver
  let target_cp_id: U64
  let target_pos: U64

  new create(
    plan': _RecoveryPlan,
    driver': _Driver,
    target_cp_id': U64,
    target_pos': U64)
  =>
    plan = plan'
    driver = driver'
    target_cp_id = target_cp_id'
    target_pos = target_pos'

class _ConnAwaitReady
  let plan: _RecoveryPlan
  let driver: _Driver
  let target_cp_id: U64
  let target_pos: U64

  new create(
    plan': _RecoveryPlan,
    driver': _Driver,
    target_cp_id': U64,
    target_pos': U64)
  =>
    plan = plan'
    driver = driver'
    target_cp_id = target_cp_id'
    target_pos = target_pos'

class _ConnReady
  let cluster_id: _Bytes
  let epoch: U64
  let driver: _Driver
  let last_cp_id: U64
  let last_saved: U64

  new create(
    cluster_id': _Bytes,
    epoch': U64,
    driver': _Driver,
    last_cp_id': U64,
    last_saved': U64)
  =>
    cluster_id = cluster_id'
    epoch = epoch'
    driver = driver'
    last_cp_id = last_cp_id'
    last_saved = last_saved'

class _ConnWaitingPrepared
  let cluster_id: _Bytes
  let epoch: U64
  let driver: _Driver
  let pause: _DriverPause
  let last_cp_id: U64
  let last_saved: U64
  let pending_cp_id: U64
  let pending_pos: U64

  new create(
    cluster_id': _Bytes,
    epoch': U64,
    driver': _Driver,
    pause': _DriverPause,
    last_cp_id': U64,
    last_saved': U64,
    pending_cp_id': U64,
    pending_pos': U64)
  =>
    cluster_id = cluster_id'
    epoch = epoch'
    driver = driver'
    pause = pause'
    last_cp_id = last_cp_id'
    last_saved = last_saved'
    pending_cp_id = pending_cp_id'
    pending_pos = pending_pos'

class _ConnCommittingLocal
  let cluster_id: _Bytes
  let epoch: U64
  let driver: _Driver
  let last_cp_id: U64
  let last_saved: U64
  let pending_cp_id: U64
  let pending_pos: U64
  let snap: _CoordSnapshot

  new create(
    cluster_id': _Bytes,
    epoch': U64,
    driver': _Driver,
    last_cp_id': U64,
    last_saved': U64,
    pending_cp_id': U64,
    pending_pos': U64,
    snap': _CoordSnapshot)
  =>
    cluster_id = cluster_id'
    epoch = epoch'
    driver = driver'
    last_cp_id = last_cp_id'
    last_saved = last_saved'
    pending_cp_id = pending_cp_id'
    pending_pos = pending_pos'
    snap = snap'

class _ConnWaitingCommitted
  let cluster_id: _Bytes
  let epoch: U64
  let driver: _Driver
  let pending_cp_id: U64
  let pending_pos: U64

  new create(
    cluster_id': _Bytes,
    epoch': U64,
    driver': _Driver,
    pending_cp_id': U64,
    pending_pos': U64)
  =>
    cluster_id = cluster_id'
    epoch = epoch'
    driver = driver'
    pending_cp_id = pending_cp_id'
    pending_pos = pending_pos'

primitive _ConnDisposed

type _ConnSessionState is
  ( _ConnOpened
  | _ConnRestoring
  | _ConnPreparedPlan
  | _ConnAwaitReady
  | _ConnReady
  | _ConnWaitingPrepared
  | _ConnCommittingLocal
  | _ConnWaitingCommitted
  | _ConnDisposed )

primitive _OpenConnectorSession
  fun apply(
    dir: files.FilePath,
    spec: _CoordinatedSpec,
    every_frames: U64,
    max_entries: USize = 64,
    max_bytes: USize = 262_144,
    hooks: (_CoordStoreHooks iso | None) = None)
    : (_ConnectorSession iso^ | String)
  =>
    if spec.role isnt _CoordConnectorRole then
      return "checkpoint / storage / wrong worker role"
    end
    if every_frames == 0 then
      return "checkpoint / write / invalid checkpoint interval"
    end
    if (max_entries == 0) or (max_bytes == 0) then
      return "checkpoint / write / invalid budget"
    end
    let local_hooks: (_CoordStoreHooks iso | None) = consume hooks
    recover
      let store_hooks: (_CoordStoreHooks | None) =
        match \exhaustive\ consume local_hooks
        | let h: _CoordStoreHooks iso => consume h
        | None => None
        end
      let store =
        match \exhaustive\ _CoordinatedStorage.open(dir, spec, store_hooks)
        | let opened: _CoordinatedStore => opened
        | _StoreLocked => return "checkpoint / storage / store locked"
        | let err: String => return err
        end
      _ConnectorSession._create(
        store, spec, every_frames, max_entries, max_bytes, store_hooks)
    end

class _ConnectorSession
  let _store: _CoordinatedStore
  let _hooks: (_CoordStoreHooks | None)
  let _spec: _CoordinatedSpec
  let _every_frames: U64
  let _max_entries: USize
  let _max_bytes: USize
  var _state: _ConnSessionState = _ConnOpened

  new _create(
    store: _CoordinatedStore,
    spec: _CoordinatedSpec,
    every_frames: U64,
    max_entries: USize,
    max_bytes: USize,
    hooks: (_CoordStoreHooks | None))
  =>
    _store = store
    _hooks = hooks
    _spec = spec
    _every_frames = every_frames
    _max_entries = max_entries
    _max_bytes = max_bytes

  fun stream_id(): String => _spec.stream_id

  fun active_epoch(): U64 =>
    match \exhaustive\ _state
    | let r: _ConnRestoring box => r.plan.active_epoch
    | let p: _ConnPreparedPlan box => p.plan.active_epoch
    | let w: _ConnAwaitReady box => w.plan.active_epoch
    | let rd: _ConnReady box => rd.epoch
    | let wp: _ConnWaitingPrepared box => wp.epoch
    | let cl: _ConnCommittingLocal box => cl.epoch
    | let wc: _ConnWaitingCommitted box => wc.epoch
    | _ConnOpened | _ConnDisposed => 0
    end

  fun cluster_id(): (_Bytes | None) =>
    match \exhaustive\ _state
    | let r: _ConnRestoring box => r.plan.cluster_id
    | let p: _ConnPreparedPlan box => p.plan.cluster_id
    | let w: _ConnAwaitReady box => w.plan.cluster_id
    | let rd: _ConnReady box => rd.cluster_id
    | let wp: _ConnWaitingPrepared box => wp.cluster_id
    | let cl: _ConnCommittingLocal box => cl.cluster_id
    | let wc: _ConnWaitingCommitted box => wc.cluster_id
    | _ConnOpened | _ConnDisposed => None
    end

  fun last_cp_id(): U64 =>
    match \exhaustive\ _state
    | let rd: _ConnReady box => rd.last_cp_id
    | let wp: _ConnWaitingPrepared box => wp.last_cp_id
    | let cl: _ConnCommittingLocal box => cl.last_cp_id
    | let wc: _ConnWaitingCommitted box => wc.pending_cp_id
    | let p: _ConnPreparedPlan box => p.target_cp_id
    | let w: _ConnAwaitReady box => w.target_cp_id
    | let r: _ConnRestoring box => r.target_cp_id
    | _ConnOpened | _ConnDisposed => 0
    end

  fun last_saved(): U64 =>
    match \exhaustive\ _state
    | let rd: _ConnReady box => rd.last_saved
    | let wp: _ConnWaitingPrepared box => wp.last_saved
    | let cl: _ConnCommittingLocal box => cl.last_saved
    | let wc: _ConnWaitingCommitted box => wc.pending_pos
    | let p: _ConnPreparedPlan box => p.target_pos
    | let w: _ConnAwaitReady box => w.target_pos
    | let r: _ConnRestoring box => r.target_pos
    | _ConnOpened | _ConnDisposed => 0
    end

  fun completed(): U64 =>
    match \exhaustive\ _state
    | let rd: _ConnReady box => rd.driver.completed()
    | let wp: _ConnWaitingPrepared box => wp.driver.completed()
    | let cl: _ConnCommittingLocal box => cl.driver.completed()
    | let wc: _ConnWaitingCommitted box => wc.driver.completed()
    | let p: _ConnPreparedPlan box => p.driver.completed()
    | let w: _ConnAwaitReady box => w.driver.completed()
    | _ConnOpened | let _: _ConnRestoring box | _ConnDisposed =>
      _Unreachable()
      0
    end

  fun should_checkpoint(): Bool =>
    match \exhaustive\ _state
    | let rd: _ConnReady box =>
      let done = rd.driver.completed()
      rd.driver.idle() and (done > rd.last_saved) and
        ((done - rd.last_saved) >= _every_frames)
    | _ConnOpened | let _: _ConnRestoring box | let _: _ConnPreparedPlan box
    | let _: _ConnAwaitReady box | let _: _ConnWaitingPrepared box
    | let _: _ConnCommittingLocal box | let _: _ConnWaitingCommitted box
    | _ConnDisposed => false
    end

  fun has_unsaved_work(): Bool =>
    match \exhaustive\ _state
    | let rd: _ConnReady box => rd.driver.completed() > rd.last_saved
    | _ConnOpened | let _: _ConnRestoring box | let _: _ConnPreparedPlan box
    | let _: _ConnAwaitReady box | let _: _ConnWaitingPrepared box
    | let _: _ConnCommittingLocal box | let _: _ConnWaitingCommitted box
    | _ConnDisposed => false
    end

  fun key_counts(): (Array[USize] val | _CountsUnavailable) =>
    match \exhaustive\ _state
    | let s: _ConnReady box => s.driver.key_counts()
    | let s: _ConnWaitingPrepared box => s.driver.key_counts()
    | let s: _ConnCommittingLocal box => s.driver.key_counts()
    | let s: _ConnWaitingCommitted box => s.driver.key_counts()
    | _ConnOpened | let _: _ConnRestoring box
    | let _: _ConnPreparedPlan box | let _: _ConnAwaitReady box
    | _ConnDisposed => _CountsUnavailable
    end

  fun driver_pending(): Bool =>
    match \exhaustive\ _state
    | let rd: _ConnReady box => rd.driver.pending()
    | _ConnOpened | let _: _ConnRestoring box | let _: _ConnPreparedPlan box
    | let _: _ConnAwaitReady box | let _: _ConnWaitingPrepared box
    | let _: _ConnCommittingLocal box | let _: _ConnWaitingCommitted box
    | _ConnDisposed => false
    end

  fun ref driver_start(payload: Array[U8] val): _Action =>
    match \exhaustive\ _state
    | let rd: _ConnReady => rd.driver.start(payload)
    | _ConnOpened | let _: _ConnRestoring | let _: _ConnPreparedPlan
    | let _: _ConnAwaitReady | let _: _ConnWaitingPrepared
    | let _: _ConnCommittingLocal | let _: _ConnWaitingCommitted
    | _ConnDisposed =>
      _Unreachable()
      "input / invalid driver state"
    end

  fun ref driver_resume(): _Action =>
    match \exhaustive\ _state
    | let rd: _ConnReady => rd.driver.resume()
    | _ConnOpened | let _: _ConnRestoring | let _: _ConnPreparedPlan
    | let _: _ConnAwaitReady | let _: _ConnWaitingPrepared
    | let _: _ConnCommittingLocal | let _: _ConnWaitingCommitted
    | _ConnDisposed =>
      _Unreachable()
      "input / invalid driver state"
    end

  fun ref driver_written(): Bool =>
    match \exhaustive\ _state
    | let rd: _ConnReady => rd.driver.written()
    | _ConnOpened | let _: _ConnRestoring | let _: _ConnPreparedPlan
    | let _: _ConnAwaitReady | let _: _ConnWaitingPrepared
    | let _: _ConnCommittingLocal | let _: _ConnWaitingCommitted
    | _ConnDisposed => false
    end

  fun ref driver_close(): (String | None) =>
    match \exhaustive\ _state
    | let rd: _ConnReady => rd.driver.close()
    | _ConnOpened | let _: _ConnRestoring | let _: _ConnPreparedPlan
    | let _: _ConnAwaitReady | let _: _ConnWaitingPrepared
    | let _: _ConnCommittingLocal | let _: _ConnWaitingCommitted
    | _ConnDisposed =>
      _Unreachable()
      "input / invalid driver state"
    end

  fun ref begin_plan(
    l_state: _ListenerDiskState,
    gen: _ClusterIdGen = _CryptoClusterIdGen)
    : (_ConnPlanReady | _ConnPlanRestoring | _PlanReject | String)
  =>
    match \exhaustive\ _state
    | _ConnOpened =>
      let c_state =
        match \exhaustive\ _store.connector_disk_state()
        | let s: _ConnectorDiskState => s
        | let err: String =>
          dispose()
          return err
        end
      let plan =
        match \exhaustive\ _RecoveryPlanner.plan(c_state, l_state, gen)
        | let p: _RecoveryPlan => p
        | let rej: _PlanReject => return rej
        end
      match \exhaustive\ plan.action
      | _ActionFresh | _ActionDiscardPreparedAndFresh =>
        match \exhaustive\ _spec.bind_fresh(plan.active_epoch)
        | let d: _Driver iso =>
          _state = _ConnPreparedPlan(plan, consume d, 0, 0)
          _ConnPlanReady(plan)
        | let err: String =>
          dispose()
          err
        end
      | let a: _ActionRestoreCurrent =>
        _start_restore(
          plan, a.cp_id, a.position, a.commit_epoch, a.expected_listener_digest)
      | let a: _ActionDiscardPreparedAndRestoreCurrent =>
        _start_restore(
          plan, a.cp_id, a.position, a.commit_epoch, a.expected_listener_digest)
      | let a: _ActionRollForwardPrepared =>
        _start_restore(
          plan, a.cp_id, a.position, a.commit_epoch, a.expected_listener_digest)
      end
    | let _: _ConnRestoring | let _: _ConnPreparedPlan
    | let _: _ConnAwaitReady | let _: _ConnReady | let _: _ConnWaitingPrepared
    | let _: _ConnCommittingLocal | let _: _ConnWaitingCommitted
    | _ConnDisposed =>
      _Unreachable()
      dispose()
      "checkpoint / read / invalid plan state"
    end

  fun ref _start_restore(
    plan: _RecoveryPlan,
    cp_id: U64,
    pos: U64,
    commit_epoch: U64,
    peer_digest: _Bytes)
    : (_ConnPlanRestoring | String)
  =>
    let meta = _ImageMeta(cp_id, pos, commit_epoch, peer_digest)
    match \exhaustive\
      _store.restore_current(
        plan.active_epoch, meta, None, _max_entries, _max_bytes)
    | let op: _CoordRestore =>
      _state = _ConnRestoring(plan, op, cp_id, pos)
      _ConnPlanRestoring(plan)
    | let err: String =>
      dispose()
      err
    end

  fun ref step_restore(): (_StepProgress | _StepDone | String) =>
    match \exhaustive\ _state
    | let r: _ConnRestoring =>
      match \exhaustive\ r.restore.step()
      | _StepProgress => _StepProgress
      | let d: _Driver iso =>
        _state =
          _ConnPreparedPlan(r.plan, consume d, r.target_cp_id, r.target_pos)
        _StepDone
      | let err: String =>
        dispose()
        err
      end
    | _ConnOpened | let _: _ConnPreparedPlan | let _: _ConnAwaitReady
    | let _: _ConnReady | let _: _ConnWaitingPrepared
    | let _: _ConnCommittingLocal | let _: _ConnWaitingCommitted
    | _ConnDisposed =>
      _Unreachable()
      dispose()
      "checkpoint / read / invalid restore state"
    end

  fun ref persist_handshake_epoch(): (_RecoverMsg | String) =>
    match \exhaustive\ _state
    | let p: _ConnPreparedPlan =>
      let old_min: U64 =
        match _store.epoch_record()
        | let ep: _EpochRecord => ep.min_peer_epoch
        else 0
        end
      match _store.write_epoch(p.plan.cluster_id, p.plan.active_epoch, old_min)
      | let err: String =>
        dispose()
        return err
      end
      _state =
        _ConnAwaitReady(p.plan, p.driver, p.target_cp_id, p.target_pos)
      _RecoverMsg(p.plan.cluster_id, p.plan.active_epoch, p.plan.action)
    | _ConnOpened | let _: _ConnRestoring | let _: _ConnAwaitReady
    | let _: _ConnReady | let _: _ConnWaitingPrepared
    | let _: _ConnCommittingLocal | let _: _ConnWaitingCommitted
    | _ConnDisposed =>
      _Unreachable()
      dispose()
      "checkpoint / storage / invalid epoch state"
    end

  fun ref confirm_peer_ready(): (String | None) =>
    match \exhaustive\ _state
    | let w: _ConnAwaitReady =>
      match
        _store.write_epoch(
          w.plan.cluster_id, w.plan.active_epoch, w.plan.active_epoch)
      | let err: String =>
        dispose()
        return err
      end
      _state =
        _ConnReady(
          w.plan.cluster_id,
          w.plan.active_epoch,
          w.driver,
          w.target_cp_id,
          w.target_pos)
      None
    | _ConnOpened | let _: _ConnRestoring | let _: _ConnPreparedPlan
    | let _: _ConnReady | let _: _ConnWaitingPrepared
    | let _: _ConnCommittingLocal | let _: _ConnWaitingCommitted
    | _ConnDisposed =>
      _Unreachable()
      dispose()
      "checkpoint / storage / invalid epoch state"
    end

  fun ref begin_prepare(): ((U64, U64) | _DriverBusy | String) =>
    match \exhaustive\ _state
    | let rd: _ConnReady =>
      match \exhaustive\ rd.driver.pause()
      | let token: _DriverPause =>
        if token.position <= rd.last_saved then
          rd.driver.unpause(token)
          return "checkpoint / write / no new frames"
        end
        let next_cp =
          try rd.last_cp_id +? 1
          else
            rd.driver.unpause(token)
            return "checkpoint / write / checkpoint id overflow"
          end
        _state =
          _ConnWaitingPrepared(
            rd.cluster_id,
            rd.epoch,
            rd.driver,
            token,
            rd.last_cp_id,
            rd.last_saved,
            next_cp,
            token.position)
        (next_cp, token.position)
      | _DriverBusy => _DriverBusy
      | _DriverStopped => "checkpoint / write / driver stopped"
      | _DriverPaused => "checkpoint / write / driver already paused"
      end
    | _ConnOpened | let _: _ConnRestoring | let _: _ConnPreparedPlan
    | let _: _ConnAwaitReady | let _: _ConnWaitingPrepared
    | let _: _ConnCommittingLocal | let _: _ConnWaitingCommitted
    | _ConnDisposed =>
      _Unreachable()
      dispose()
      "checkpoint / write / invalid checkpoint state"
    end

  fun ref begin_local_commit(cp_id: U64, l_digest: _Bytes): (String | None) =>
    match \exhaustive\ _state
    | let w: _ConnWaitingPrepared =>
      if cp_id != w.pending_cp_id then
        dispose()
        return "checkpoint / write / checkpoint id mismatch"
      end
      match \exhaustive\
        _store.commit_connector(
          w.driver,
          w.pause,
          cp_id,
          w.epoch,
          l_digest,
          _max_entries,
          _max_bytes)
      | let snap: _CoordSnapshot =>
        _state =
          _ConnCommittingLocal(
            w.cluster_id,
            w.epoch,
            w.driver,
            w.last_cp_id,
            w.last_saved,
            w.pending_cp_id,
            w.pending_pos,
            snap)
        None
      | let err: String =>
        dispose()
        err
      end
    | _ConnOpened | let _: _ConnRestoring | let _: _ConnPreparedPlan
    | let _: _ConnAwaitReady | let _: _ConnReady
    | let _: _ConnCommittingLocal | let _: _ConnWaitingCommitted
    | _ConnDisposed =>
      _Unreachable()
      dispose()
      "checkpoint / write / invalid checkpoint state"
    end

  fun ref step_local_commit(): (_StepProgress | (U64, U64) | String) =>
    match \exhaustive\ _state
    | let c: _ConnCommittingLocal =>
      match \exhaustive\ c.snap.step()
      | _StepProgress => _StepProgress
      | _StepDone =>
        _state =
          _ConnWaitingCommitted(
            c.cluster_id, c.epoch, c.driver, c.pending_cp_id, c.pending_pos)
        (c.pending_cp_id, c.pending_pos)
      | let err: String =>
        dispose()
        err
      end
    | _ConnOpened | let _: _ConnRestoring | let _: _ConnPreparedPlan
    | let _: _ConnAwaitReady | let _: _ConnReady | let _: _ConnWaitingPrepared
    | let _: _ConnWaitingCommitted | _ConnDisposed =>
      _Unreachable()
      dispose()
      "checkpoint / write / invalid checkpoint state"
    end

  fun ref finish_commit(cp_id: U64): (U64 | String) =>
    match \exhaustive\ _state
    | let w: _ConnWaitingCommitted =>
      if cp_id != w.pending_cp_id then
        dispose()
        return "checkpoint / write / checkpoint id mismatch"
      end
      _state =
        _ConnReady(
          w.cluster_id, w.epoch, w.driver, w.pending_cp_id, w.pending_pos)
      match _hooks
      | let h: _CoordStoreHooks => h.before_ack()
      end
      w.pending_pos
    | _ConnOpened | let _: _ConnRestoring | let _: _ConnPreparedPlan
    | let _: _ConnAwaitReady | let _: _ConnReady | let _: _ConnWaitingPrepared
    | let _: _ConnCommittingLocal | _ConnDisposed =>
      _Unreachable()
      dispose()
      "checkpoint / write / invalid checkpoint state"
    end

  fun ref dispose() =>
    match \exhaustive\ _state
    | let r: _ConnRestoring => r.restore.abort()
    | let w: _ConnWaitingPrepared => w.driver.unpause(w.pause)
    | let c: _ConnCommittingLocal => c.snap.abort()
    | _ConnOpened | let _: _ConnPreparedPlan | let _: _ConnAwaitReady
    | let _: _ConnReady | let _: _ConnWaitingCommitted | _ConnDisposed => None
    end
    _state = _ConnDisposed
    _store.dispose()

primitive _ListOpened

class _ListRestoring
  let cluster_id: _Bytes
  let epoch: U64
  let restore: _CoordRestore
  let target_cp_id: U64
  let target_pos: U64

  new create(
    cluster_id': _Bytes,
    epoch': U64,
    restore': _CoordRestore,
    target_cp_id': U64,
    target_pos': U64)
  =>
    cluster_id = cluster_id'
    epoch = epoch'
    restore = restore'
    target_cp_id = target_cp_id'
    target_pos = target_pos'

class _ListAwaitSink
  let cluster_id: _Bytes
  let epoch: U64
  let driver: _Driver
  let last_cp_id: U64
  let last_saved: U64

  new create(
    cluster_id': _Bytes,
    epoch': U64,
    driver': _Driver,
    last_cp_id': U64,
    last_saved': U64)
  =>
    cluster_id = cluster_id'
    epoch = epoch'
    driver = driver'
    last_cp_id = last_cp_id'
    last_saved = last_saved'

class _ListReady
  let cluster_id: _Bytes
  let epoch: U64
  let driver: _Driver
  let last_cp_id: U64
  let last_saved: U64

  new create(
    cluster_id': _Bytes,
    epoch': U64,
    driver': _Driver,
    last_cp_id': U64,
    last_saved': U64)
  =>
    cluster_id = cluster_id'
    epoch = epoch'
    driver = driver'
    last_cp_id = last_cp_id'
    last_saved = last_saved'

class _ListPreparing
  let cluster_id: _Bytes
  let epoch: U64
  let driver: _Driver
  let last_cp_id: U64
  let last_saved: U64
  let pending_cp_id: U64
  let pending_pos: U64
  let snap: _CoordSnapshot

  new create(
    cluster_id': _Bytes,
    epoch': U64,
    driver': _Driver,
    last_cp_id': U64,
    last_saved': U64,
    pending_cp_id': U64,
    pending_pos': U64,
    snap': _CoordSnapshot)
  =>
    cluster_id = cluster_id'
    epoch = epoch'
    driver = driver'
    last_cp_id = last_cp_id'
    last_saved = last_saved'
    pending_cp_id = pending_cp_id'
    pending_pos = pending_pos'
    snap = snap'

class _ListPrepared
  let cluster_id: _Bytes
  let epoch: U64
  let driver: _Driver
  let pause: _DriverPause
  let last_cp_id: U64
  let last_saved: U64
  let meta: _ImageMeta

  new create(
    cluster_id': _Bytes,
    epoch': U64,
    driver': _Driver,
    pause': _DriverPause,
    last_cp_id': U64,
    last_saved': U64,
    meta': _ImageMeta)
  =>
    cluster_id = cluster_id'
    epoch = epoch'
    driver = driver'
    pause = pause'
    last_cp_id = last_cp_id'
    last_saved = last_saved'
    meta = meta'

primitive _ListDisposed

type _ListSessionState is
  ( _ListOpened
  | _ListRestoring
  | _ListAwaitSink
  | _ListReady
  | _ListPreparing
  | _ListPrepared
  | _ListDisposed )

primitive _OpenListenerSession
  fun apply(
    dir: files.FilePath,
    spec: _CoordinatedSpec,
    max_entries: USize = 64,
    max_bytes: USize = 262_144,
    hooks: (_CoordStoreHooks iso | None) = None)
    : (_ListenerSession iso^ | String)
  =>
    if spec.role isnt _CoordListenerRole then
      return "checkpoint / storage / wrong worker role"
    end
    if (max_entries == 0) or (max_bytes == 0) then
      return "checkpoint / write / invalid budget"
    end
    let local_hooks: (_CoordStoreHooks iso | None) = consume hooks
    recover
      let store_hooks: (_CoordStoreHooks | None) =
        match \exhaustive\ consume local_hooks
        | let h: _CoordStoreHooks iso => consume h
        | None => None
        end
      let store =
        match \exhaustive\ _CoordinatedStorage.open(dir, spec, store_hooks)
        | let opened: _CoordinatedStore => opened
        | _StoreLocked => return "checkpoint / storage / store locked"
        | let err: String => return err
        end
      _ListenerSession._create(store, spec, max_entries, max_bytes, store_hooks)
    end

class _ListenerSession
  let _store: _CoordinatedStore
  let _hooks: (_CoordStoreHooks | None)
  let _spec: _CoordinatedSpec
  let _max_entries: USize
  let _max_bytes: USize
  var _state: _ListSessionState = _ListOpened

  new _create(
    store: _CoordinatedStore,
    spec: _CoordinatedSpec,
    max_entries: USize,
    max_bytes: USize,
    hooks: (_CoordStoreHooks | None))
  =>
    _store = store
    _hooks = hooks
    _spec = spec
    _max_entries = max_entries
    _max_bytes = max_bytes

  fun disk_state(): (_ListenerDiskState | String) =>
    match \exhaustive\ _state
    | _ListOpened => _store.listener_disk_state()
    | let _: _ListRestoring box | let _: _ListAwaitSink box
    | let _: _ListReady box | let _: _ListPreparing box
    | let _: _ListPrepared box | _ListDisposed =>
      "checkpoint / storage / invalid session state"
    end

  fun active_epoch(): U64 =>
    match \exhaustive\ _state
    | let r: _ListRestoring box => r.epoch
    | let a: _ListAwaitSink box => a.epoch
    | let rd: _ListReady box => rd.epoch
    | let p: _ListPreparing box => p.epoch
    | let pr: _ListPrepared box => pr.epoch
    | _ListOpened | _ListDisposed => 0
    end

  fun cluster_id(): (_Bytes | None) =>
    match \exhaustive\ _state
    | let r: _ListRestoring box => r.cluster_id
    | let a: _ListAwaitSink box => a.cluster_id
    | let rd: _ListReady box => rd.cluster_id
    | let p: _ListPreparing box => p.cluster_id
    | let pr: _ListPrepared box => pr.cluster_id
    | _ListOpened | _ListDisposed => None
    end

  fun last_cp_id(): U64 =>
    match \exhaustive\ _state
    | let r: _ListRestoring box => r.target_cp_id
    | let a: _ListAwaitSink box => a.last_cp_id
    | let rd: _ListReady box => rd.last_cp_id
    | let p: _ListPreparing box => p.last_cp_id
    | let pr: _ListPrepared box => pr.last_cp_id
    | _ListOpened | _ListDisposed => 0
    end

  fun last_saved(): U64 =>
    match \exhaustive\ _state
    | let r: _ListRestoring box => r.target_pos
    | let a: _ListAwaitSink box => a.last_saved
    | let rd: _ListReady box => rd.last_saved
    | let p: _ListPreparing box => p.last_saved
    | let pr: _ListPrepared box => pr.last_saved
    | _ListOpened | _ListDisposed => 0
    end

  fun completed(): U64 =>
    match \exhaustive\ _state
    | let rd: _ListReady box => rd.driver.completed()
    | let p: _ListPreparing box => p.driver.completed()
    | let pr: _ListPrepared box => pr.driver.completed()
    | let a: _ListAwaitSink box => a.driver.completed()
    | _ListOpened | let _: _ListRestoring box | _ListDisposed =>
      _Unreachable()
      0
    end

  fun original_frame(): U64 =>
    match \exhaustive\ _state
    | let rd: _ListReady box => rd.driver.original_frame()
    | let p: _ListPreparing box => p.driver.original_frame()
    | let pr: _ListPrepared box => pr.driver.original_frame()
    | let a: _ListAwaitSink box => a.driver.original_frame()
    | _ListOpened | let _: _ListRestoring box | _ListDisposed =>
      _Unreachable()
      0
    end

  fun key_counts(): (Array[USize] val | _CountsUnavailable) =>
    match \exhaustive\ _state
    | let s: _ListReady box => s.driver.key_counts()
    | let s: _ListPreparing box => s.driver.key_counts()
    | let s: _ListPrepared box => s.driver.key_counts()
    | _ListOpened | let _: _ListRestoring box
    | let _: _ListAwaitSink box
    | _ListDisposed => _CountsUnavailable
    end

  fun driver_pending(): Bool =>
    match \exhaustive\ _state
    | let rd: _ListReady box => rd.driver.pending()
    | _ListOpened | let _: _ListRestoring box | let _: _ListAwaitSink box
    | let _: _ListPreparing box | let _: _ListPrepared box
    | _ListDisposed => false
    end

  fun ref driver_start(payload: Array[U8] val): _Action =>
    match \exhaustive\ _state
    | let rd: _ListReady => rd.driver.start(payload)
    | _ListOpened | let _: _ListRestoring | let _: _ListAwaitSink
    | let _: _ListPreparing | let _: _ListPrepared | _ListDisposed =>
      _Unreachable()
      "peer / invalid driver state"
    end

  fun ref driver_resume(): _Action =>
    match \exhaustive\ _state
    | let rd: _ListReady => rd.driver.resume()
    | _ListOpened | let _: _ListRestoring | let _: _ListAwaitSink
    | let _: _ListPreparing | let _: _ListPrepared | _ListDisposed =>
      _Unreachable()
      "peer / invalid driver state"
    end

  fun ref driver_written(): Bool =>
    match \exhaustive\ _state
    | let rd: _ListReady => rd.driver.written()
    | _ListOpened | let _: _ListRestoring | let _: _ListAwaitSink
    | let _: _ListPreparing | let _: _ListPrepared | _ListDisposed => false
    end

  fun ref driver_close(): (String | None) =>
    match \exhaustive\ _state
    | let rd: _ListReady => rd.driver.close()
    | _ListOpened | let _: _ListRestoring | let _: _ListAwaitSink
    | let _: _ListPreparing | let _: _ListPrepared | _ListDisposed =>
      _Unreachable()
      "peer / invalid driver state"
    end

  fun ref begin_recovery(msg: _RecoverMsg)
    : (_ListRecoveryReady | _ListRecoveryRestoring | _PlanReject | String)
  =>
    match \exhaustive\ _state
    | _ListOpened =>
      let local =
        match \exhaustive\ _store.listener_disk_state()
        | let s: _ListenerDiskState => s
        | let err: String =>
          dispose()
          return err
        end
      let action =
        match \exhaustive\ _RecoveryPlanner.validate_listener(local, true, msg)
        | let a: _RecoveryAction => a
        | let rej: _PlanReject => return rej
        end
      match \exhaustive\ action
      | _ActionFresh =>
        _bind_fresh(msg.cluster_id, msg.active_epoch)
      | _ActionDiscardPreparedAndFresh =>
        match _store.discard_prepared()
        | let err: String =>
          dispose()
          return err
        end
        _bind_fresh(msg.cluster_id, msg.active_epoch)
      | let a: _ActionRestoreCurrent =>
        _start_restore_current(
          msg.cluster_id,
          msg.active_epoch,
          a.cp_id,
          a.position,
          a.commit_epoch,
          a.expected_listener_digest)
      | let a: _ActionDiscardPreparedAndRestoreCurrent =>
        match _store.discard_prepared()
        | let err: String =>
          dispose()
          return err
        end
        _start_restore_current(
          msg.cluster_id,
          msg.active_epoch,
          a.cp_id,
          a.position,
          a.commit_epoch,
          a.expected_listener_digest)
      | let a: _ActionRollForwardPrepared =>
        let meta =
          _ImageMeta(a.cp_id, a.position, a.commit_epoch, _DigestBytes.zero())
        match \exhaustive\
          _store.roll_forward_prepared(
            msg.active_epoch,
            meta,
            a.expected_listener_digest,
            _max_entries,
            _max_bytes)
        | let op: _CoordRestore =>
          _state =
            _ListRestoring(
              msg.cluster_id, msg.active_epoch, op, a.cp_id, a.position)
          _ListRecoveryRestoring(a.cp_id, a.position)
        | let err: String =>
          dispose()
          err
        end
      end
    | let _: _ListRestoring | let _: _ListAwaitSink | let _: _ListReady
    | let _: _ListPreparing | let _: _ListPrepared | _ListDisposed =>
      _Unreachable()
      dispose()
      "checkpoint / read / invalid recovery state"
    end

  fun ref _bind_fresh(cluster_id': _Bytes, epoch: U64)
    : (_ListRecoveryReady | String)
  =>
    match \exhaustive\ _spec.bind_fresh(epoch)
    | let d: _Driver iso =>
      _state = _ListAwaitSink(cluster_id', epoch, consume d, 0, 0)
      _ListRecoveryReady(0, 0)
    | let err: String =>
      dispose()
      err
    end

  fun ref _start_restore_current(
    cluster_id': _Bytes,
    epoch: U64,
    cp_id: U64,
    pos: U64,
    commit_epoch: U64,
    expected_digest: _Bytes)
    : (_ListRecoveryRestoring | String)
  =>
    let meta = _ImageMeta(cp_id, pos, commit_epoch, _DigestBytes.zero())
    match \exhaustive\
      _store.restore_current(
        epoch, meta, expected_digest, _max_entries, _max_bytes)
    | let op: _CoordRestore =>
      _state = _ListRestoring(cluster_id', epoch, op, cp_id, pos)
      _ListRecoveryRestoring(cp_id, pos)
    | let err: String =>
      dispose()
      err
    end

  fun ref step_restore(): (_StepProgress | _StepDone | String) =>
    match \exhaustive\ _state
    | let r: _ListRestoring =>
      match \exhaustive\ r.restore.step()
      | _StepProgress => _StepProgress
      | let d: _Driver iso =>
        _state =
          _ListAwaitSink(
            r.cluster_id, r.epoch, consume d, r.target_cp_id, r.target_pos)
        _StepDone
      | let err: String =>
        dispose()
        err
      end
    | _ListOpened | let _: _ListAwaitSink | let _: _ListReady
    | let _: _ListPreparing | let _: _ListPrepared | _ListDisposed =>
      _Unreachable()
      dispose()
      "checkpoint / read / invalid restore state"
    end

  fun ref before_sink() =>
    match _hooks
    | let h: _CoordStoreHooks => h.before_sink()
    end

  fun ref persist_epoch(): (String | None) =>
    match \exhaustive\ _state
    | let a: _ListAwaitSink =>
      match _store.write_epoch(a.cluster_id, a.epoch, 0)
      | let err: String =>
        dispose()
        return err
      end
      _state =
        _ListReady(a.cluster_id, a.epoch, a.driver, a.last_cp_id, a.last_saved)
      None
    | _ListOpened | let _: _ListRestoring | let _: _ListReady
    | let _: _ListPreparing | let _: _ListPrepared | _ListDisposed =>
      _Unreachable()
      dispose()
      "checkpoint / storage / invalid epoch state"
    end

  fun ref begin_prepare(cp_id: U64, pos: U64): (_DriverBusy | String | None) =>
    match \exhaustive\ _state
    | let rd: _ListReady =>
      match \exhaustive\
        _store.prepare_listener(
          rd.driver, cp_id, pos, rd.epoch, _max_entries, _max_bytes)
      | let snap: _CoordSnapshot =>
        _state =
          _ListPreparing(
            rd.cluster_id,
            rd.epoch,
            rd.driver,
            rd.last_cp_id,
            rd.last_saved,
            cp_id,
            pos,
            snap)
        None
      | _DriverBusy => _DriverBusy
      | let err: String =>
        dispose()
        err
      end
    | _ListOpened | let _: _ListRestoring | let _: _ListAwaitSink
    | let _: _ListPreparing | let _: _ListPrepared | _ListDisposed =>
      _Unreachable()
      dispose()
      "checkpoint / write / invalid checkpoint state"
    end

  fun ref step_prepare(): (_StepProgress | (U64, _Bytes) | String) =>
    match \exhaustive\ _state
    | let p: _ListPreparing =>
      match \exhaustive\ p.snap.step()
      | _StepProgress => _StepProgress
      | _StepDone =>
        match (p.snap.pause(), p.snap.digest())
        | (let pause: _DriverPause, let digest: _Bytes) =>
          _state =
            _ListPrepared(
              p.cluster_id,
              p.epoch,
              p.driver,
              pause,
              p.last_cp_id,
              p.last_saved,
              p.snap.meta())
          (p.pending_cp_id, digest)
        else
          dispose()
          "checkpoint / write / missing prepare result"
        end
      | let err: String =>
        dispose()
        err
      end
    | _ListOpened | let _: _ListRestoring | let _: _ListAwaitSink
    | let _: _ListReady | let _: _ListPrepared | _ListDisposed =>
      _Unreachable()
      dispose()
      "checkpoint / write / invalid checkpoint state"
    end

  fun ref commit_prepared(cp_id: U64): (String | None) =>
    match \exhaustive\ _state
    | let p: _ListPrepared =>
      if cp_id != p.meta.cp_id then
        dispose()
        return "checkpoint / write / checkpoint id mismatch"
      end
      match \exhaustive\ _store.commit_prepared(p.driver, p.pause, p.meta)
      | None =>
        p.driver.advance_floor(p.meta.position)
        _state =
          _ListReady(
            p.cluster_id, p.epoch, p.driver, p.meta.cp_id, p.meta.position)
        None
      | let err: String =>
        dispose()
        err
      end
    | _ListOpened | let _: _ListRestoring | let _: _ListAwaitSink
    | let _: _ListReady | let _: _ListPreparing | _ListDisposed =>
      _Unreachable()
      dispose()
      "checkpoint / write / invalid checkpoint state"
    end

  fun ref dispose() =>
    match \exhaustive\ _state
    | let r: _ListRestoring => r.restore.abort()
    | let p: _ListPreparing => p.snap.abort()
    | let pr: _ListPrepared => pr.driver.unpause(pr.pause)
    | _ListOpened | let _: _ListAwaitSink | let _: _ListReady
    | _ListDisposed => None
    end
    _state = _ListDisposed
    _store.dispose()
