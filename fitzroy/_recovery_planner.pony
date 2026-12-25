use crypto = "crypto"

primitive _CryptoClusterIdGen is _ClusterIdGen
  fun apply(): _Bytes ? =>
    var attempts: USize = 0
    while attempts < 4 do
      let bytes = crypto.RandBytes(16)?
      if _ClusterIdBytes.valid(bytes) then return bytes end
      attempts = attempts + 1
    end
    error

primitive _ClusterIdBytes
  fun valid(bytes: _Bytes): Bool =>
    if bytes.size() != 16 then return false end
    var i: USize = 0
    while i < 16 do
      try
        if bytes(i)? != 0 then return true end
      else
        _Unreachable()
        return false
      end
      i = i + 1
    end
    false

class val _ConnectorDiskState
  let epoch: (_EpochRecord | None)
  let current: (_ImageMeta | None)

  new val create(
    epoch': (_EpochRecord | None),
    current': (_ImageMeta | None))
  =>
    epoch = epoch'
    current = current'

// _RecoveryPlanner checks epoch.spec_digest length only; callers without the
// Listener's local spec digest may pass _DigestBytes.zero().
class val _ListenerDiskState
  let epoch: (_EpochRecord | None)
  let current: (_ImageMeta | None)
  let prepared: (_ImageMeta | None)

  new val create(
    epoch': (_EpochRecord | None),
    current': (_ImageMeta | None),
    prepared': (_ImageMeta | None))
  =>
    epoch = epoch'
    current = current'
    prepared = prepared'

primitive _ActionFresh
primitive _ActionDiscardPreparedAndFresh

class val _ActionRestoreCurrent
  let cp_id: U64
  let position: U64
  let commit_epoch: U64
  let expected_listener_digest: _Bytes

  new val create(
    cp_id': U64,
    position': U64,
    commit_epoch': U64,
    expected_listener_digest': _Bytes)
  =>
    cp_id = cp_id'
    position = position'
    commit_epoch = commit_epoch'
    expected_listener_digest = expected_listener_digest'

class val _ActionDiscardPreparedAndRestoreCurrent
  let cp_id: U64
  let position: U64
  let commit_epoch: U64
  let expected_listener_digest: _Bytes

  new val create(
    cp_id': U64,
    position': U64,
    commit_epoch': U64,
    expected_listener_digest': _Bytes)
  =>
    cp_id = cp_id'
    position = position'
    commit_epoch = commit_epoch'
    expected_listener_digest = expected_listener_digest'

class val _ActionRollForwardPrepared
  let cp_id: U64
  let position: U64
  let commit_epoch: U64
  let expected_listener_digest: _Bytes

  new val create(
    cp_id': U64,
    position': U64,
    commit_epoch': U64,
    expected_listener_digest': _Bytes)
  =>
    cp_id = cp_id'
    position = position'
    commit_epoch = commit_epoch'
    expected_listener_digest = expected_listener_digest'

type _RecoveryAction is
  ( _ActionFresh
  | _ActionDiscardPreparedAndFresh
  | _ActionRestoreCurrent
  | _ActionDiscardPreparedAndRestoreCurrent
  | _ActionRollForwardPrepared )

class val _RecoveryPlan
  let cluster_id: _Bytes
  let active_epoch: U64
  let action: _RecoveryAction

  new val create(
    cluster_id': _Bytes,
    active_epoch': U64,
    action': _RecoveryAction)
  =>
    cluster_id = cluster_id'
    active_epoch = active_epoch'
    action = action'

class val _RecoverMsg
  let cluster_id: _Bytes
  let active_epoch: U64
  let action: _RecoveryAction

  new val create(
    cluster_id': _Bytes,
    active_epoch': U64,
    action': _RecoveryAction)
  =>
    cluster_id = cluster_id'
    active_epoch = active_epoch'
    action = action'

  fun valid(): Bool =>
    if (not _ClusterIdBytes.valid(cluster_id)) or (active_epoch == 0) then
      return false
    end
    match \exhaustive\ action
    | _ActionFresh | _ActionDiscardPreparedAndFresh => true
    | let a: _ActionRestoreCurrent =>
      _valid_target(
        a.cp_id, a.position, a.commit_epoch, a.expected_listener_digest)
    | let a: _ActionDiscardPreparedAndRestoreCurrent =>
      _valid_target(
        a.cp_id, a.position, a.commit_epoch, a.expected_listener_digest)
    | let a: _ActionRollForwardPrepared =>
      _valid_target(
        a.cp_id, a.position, a.commit_epoch, a.expected_listener_digest)
    end

  fun _valid_target(
    cp_id: U64,
    position: U64,
    commit_epoch: U64,
    digest: _Bytes)
    : Bool
  =>
    (cp_id > 0) and (position > 0) and (commit_epoch > 0) and
      (commit_epoch < active_epoch) and (digest.size() == 32)

  fun target(): (U64, U64) =>
    match \exhaustive\ action
    | _ActionFresh | _ActionDiscardPreparedAndFresh => (0, 0)
    | let a: _ActionRestoreCurrent => (a.cp_id, a.position)
    | let a: _ActionDiscardPreparedAndRestoreCurrent => (a.cp_id, a.position)
    | let a: _ActionRollForwardPrepared => (a.cp_id, a.position)
    end

class val _PlanReject
  let reason: String

  new val create(reason': String) => reason = reason'

primitive _RecoveryPlanner
  fun plan(
    c: _ConnectorDiskState,
    l: _ListenerDiskState,
    gen: _ClusterIdGen = _CryptoClusterIdGen)
    : (_RecoveryPlan | _PlanReject)
  =>
    match _check_connector(c)
    | let rej: _PlanReject => return rej
    end
    match _check_listener(l)
    | let rej: _PlanReject => return rej
    end
    match \exhaustive\ (c.epoch, l.epoch)
    | (None, None) =>
      let cid =
        try
          let generated = gen()?
          if not _ClusterIdBytes.valid(generated) then
            return _PlanReject("checkpoint / invalid cluster id")
          end
          generated
        else
          return _PlanReject("checkpoint / cannot generate cluster id")
        end
      _RecoveryPlan(cid, 1, _ActionFresh)
    | (None, let _: _EpochRecord) =>
      _PlanReject("checkpoint / stale epoch")
    | (let ce: _EpochRecord, None) =>
      if (ce.min_peer_epoch == 0) and (c.current is None) then
        let next_ep =
          try ce.epoch +? 1
          else return _PlanReject("checkpoint / epoch overflow")
          end
        _RecoveryPlan(ce.cluster_id, next_ep, _ActionFresh)
      else
        _PlanReject("checkpoint / stale epoch")
      end
    | (let ce: _EpochRecord, let le: _EpochRecord) =>
      if not _DigestBytes.equal(ce.cluster_id, le.cluster_id) then
        return _PlanReject("checkpoint / cluster mismatch")
      end
      if (le.epoch < ce.min_peer_epoch) or (le.epoch > ce.epoch) then
        return _PlanReject("checkpoint / stale epoch")
      end
      match l.current
      | let lm: _ImageMeta if lm.commit_epoch > ce.min_peer_epoch =>
        return _PlanReject("checkpoint / stale epoch")
      end
      match l.prepared
      | let pm: _ImageMeta if pm.commit_epoch > ce.min_peer_epoch =>
        return _PlanReject("checkpoint / stale epoch")
      end
      let next_ep =
        try ce.epoch +? 1
        else return _PlanReject("checkpoint / epoch overflow")
        end
      let action =
        match \exhaustive\ _reconcile(c.current, l.current, l.prepared)
        | let chosen: _RecoveryAction => chosen
        | let rej: _PlanReject => return rej
        end
      _RecoveryPlan(ce.cluster_id, next_ep, action)
    end

  fun validate_listener(
    local: _ListenerDiskState,
    wire_desc_ok: Bool,
    msg: _RecoverMsg)
    : (_RecoveryAction | _PlanReject)
  =>
    if not wire_desc_ok then
      return _PlanReject("peer / job mismatch")
    end
    match _check_listener(local)
    | let rej: _PlanReject => return rej
    end
    if not _ClusterIdBytes.valid(msg.cluster_id) then
      return _PlanReject("checkpoint / invalid cluster id")
    end
    match \exhaustive\ local.epoch
    | None =>
      if msg.active_epoch == 0 then
        return _PlanReject("checkpoint / stale epoch")
      end
      match msg.action
      | _ActionFresh => _ActionFresh
      else _PlanReject("checkpoint / inconsistent state")
      end
    | let le: _EpochRecord =>
      if not _DigestBytes.equal(msg.cluster_id, le.cluster_id) then
        return _PlanReject("checkpoint / cluster mismatch")
      end
      if msg.active_epoch <= le.epoch then
        return _PlanReject("checkpoint / stale epoch")
      end
      _validate_listener_action(local.current, local.prepared, msg.action)
    end

  fun _validate_listener_action(
    l_cur: (_ImageMeta | None),
    l_prep: (_ImageMeta | None),
    action: _RecoveryAction)
    : (_RecoveryAction | _PlanReject)
  =>
    match \exhaustive\ action
    | _ActionFresh =>
      if (l_cur is None) and (l_prep is None) then _ActionFresh
      else _PlanReject("checkpoint / inconsistent state")
      end
    | _ActionDiscardPreparedAndFresh =>
      match (l_cur, l_prep)
      | (None, let _: _ImageMeta) => _ActionDiscardPreparedAndFresh
      else _PlanReject("checkpoint / inconsistent state")
      end
    | let a: _ActionRestoreCurrent =>
      if a.expected_listener_digest.size() != 32 then
        return _PlanReject("checkpoint / inconsistent state")
      end
      match (l_cur, l_prep)
      | (let cur: _ImageMeta, None) if _meta_matches_target(
        cur, a.cp_id, a.position, a.commit_epoch)
      =>
        a
      else _PlanReject("checkpoint / inconsistent state")
      end
    | let a: _ActionDiscardPreparedAndRestoreCurrent =>
      if a.expected_listener_digest.size() != 32 then
        return _PlanReject("checkpoint / inconsistent state")
      end
      match (l_cur, l_prep)
      | (let cur: _ImageMeta, let _: _ImageMeta) if _meta_matches_target(
        cur, a.cp_id, a.position, a.commit_epoch)
      =>
        a
      else _PlanReject("checkpoint / inconsistent state")
      end
    | let a: _ActionRollForwardPrepared =>
      if a.expected_listener_digest.size() != 32 then
        return _PlanReject("checkpoint / inconsistent state")
      end
      match l_prep
      | let prep: _ImageMeta if _meta_matches_target(
        prep, a.cp_id, a.position, a.commit_epoch)
      =>
        let ok_base =
          match \exhaustive\ l_cur
          | None => a.cp_id == 1
          | let cur: _ImageMeta => _next_cp(cur.cp_id, a.cp_id)
          end
        if ok_base then a
        else _PlanReject("checkpoint / inconsistent state")
        end
      else _PlanReject("checkpoint / inconsistent state")
      end
    end

  fun _reconcile(
    c_cur: (_ImageMeta | None),
    l_cur: (_ImageMeta | None),
    l_prep: (_ImageMeta | None))
    : (_RecoveryAction | _PlanReject)
  =>
    match \exhaustive\ c_cur
    | None =>
      match \exhaustive\ (l_cur, l_prep)
      | (None, None) => _ActionFresh
      | (None, let _: _ImageMeta) => _ActionDiscardPreparedAndFresh
      | (let _: _ImageMeta, _) =>
        _PlanReject("checkpoint / inconsistent state")
      end
    | let cm: _ImageMeta =>
      match \exhaustive\ (l_cur, l_prep)
      | (let lm: _ImageMeta, None) if lm.matches_position(cm) =>
        _ActionRestoreCurrent(
          cm.cp_id, cm.position, cm.commit_epoch, cm.peer_digest)
      | (let lm: _ImageMeta, let _: _ImageMeta) if lm.matches_position(cm) =>
        _ActionDiscardPreparedAndRestoreCurrent(
          cm.cp_id, cm.position, cm.commit_epoch, cm.peer_digest)
      | (None, let pm: _ImageMeta) if (cm.cp_id == 1) and
        pm.matches_position(cm)
      =>
        _ActionRollForwardPrepared(
          cm.cp_id, cm.position, cm.commit_epoch, cm.peer_digest)
      | (let lm: _ImageMeta, let pm: _ImageMeta) if
        _next_cp(lm.cp_id, cm.cp_id) and pm.matches_position(cm)
      =>
        _ActionRollForwardPrepared(
          cm.cp_id, cm.position, cm.commit_epoch, cm.peer_digest)
      else
        _PlanReject("checkpoint / inconsistent state")
      end
    end

  fun _next_cp(prev: U64, next: U64): Bool =>
    try (prev +? 1) == next else false end

  fun _meta_matches_target(
    meta: _ImageMeta,
    cp_id: U64,
    pos: U64,
    commit_epoch: U64)
    : Bool
  =>
    (meta.cp_id == cp_id) and (meta.position == pos) and
      (meta.commit_epoch == commit_epoch)

  fun _check_connector(c: _ConnectorDiskState): (_PlanReject | None) =>
    match \exhaustive\ c.epoch
    | None =>
      if c.current isnt None then
        return _PlanReject("checkpoint / inconsistent state")
      end
    | let ce: _EpochRecord =>
      if not ce.valid_self(_CoordConnectorRole) then
        return _PlanReject("checkpoint / inconsistent state")
      end
      match c.current
      | let cm: _ImageMeta =>
        if (not cm.valid_for(_CoordConnectorRole)) or
          (cm.commit_epoch > ce.min_peer_epoch)
        then
          return _PlanReject("checkpoint / inconsistent state")
        end
      end
    end
    None

  fun _check_listener(l: _ListenerDiskState): (_PlanReject | None) =>
    match \exhaustive\ l.epoch
    | None =>
      if (l.current isnt None) or (l.prepared isnt None) then
        return _PlanReject("checkpoint / inconsistent state")
      end
    | let le: _EpochRecord =>
      if not le.valid_self(_CoordListenerRole) then
        return _PlanReject("checkpoint / inconsistent state")
      end
      match l.current
      | let lm: _ImageMeta =>
        if (not lm.valid_for(_CoordListenerRole)) or
          (lm.commit_epoch > le.epoch)
        then
          return _PlanReject("checkpoint / inconsistent state")
        end
      end
      match l.prepared
      | let pm: _ImageMeta =>
        if (not pm.valid_for(_CoordListenerRole)) or
          (pm.commit_epoch > le.epoch) or
          (not pm.follows(l.current))
        then
          return _PlanReject("checkpoint / inconsistent state")
        end
      end
    end
    None
