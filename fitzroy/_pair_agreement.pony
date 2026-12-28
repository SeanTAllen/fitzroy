// Listener metadata has no peer digest. Keep the actual image digest
// separate so the raw recovery planner can check the same coordinates.
class val _PairClaim
  let meta: _ImageMeta
  let digest: _Bytes

  new val create(meta': _ImageMeta, digest': _Bytes) =>
    meta = meta'
    digest = digest'

  fun valid(): Bool =>
    meta.valid_for(_CoordListenerRole) and (meta.position >= meta.cp_id) and
      (digest.size() == 32)

class val _PairSummary
  let wire: String
  let cluster: _Bytes
  let epoch: U64
  let pending: Bool
  let current: (_PairClaim | None)
  let prepared: (_PairClaim | None)

  new val create(
    wire': String,
    cluster': _Bytes,
    epoch': U64,
    pending': Bool,
    current': (_PairClaim | None),
    prepared': (_PairClaim | None))
  =>
    wire = wire'
    cluster = cluster'
    epoch = epoch'
    pending = pending'
    current = current'
    prepared = prepared'

  fun state(): _ListenerDiskState ? =>
    if epoch == 0 then
      if pending or (current isnt None) or (prepared isnt None) then error end
      return _ListenerDiskState(None, None, None)
    end
    if pending and (prepared isnt None) then error end
    let record =
      _EpochRecord(_CoordListenerRole, cluster, epoch, 0, _DigestBytes.zero())
    _ListenerDiskState(record, _meta(current)?, _meta(prepared)?)

  fun _meta(claim: (_PairClaim | None)): (_ImageMeta | None) ? =>
    match claim
    | let c: _PairClaim =>
      if not c.valid() then error end
      c.meta
    end

  fun accepts(action: _RecoveryAction): Bool =>
    match \exhaustive\ action
    | _ActionFresh | _ActionDiscardPreparedAndFresh => true
    | let a: _ActionRestoreCurrent =>
      _matches(current, a.expected_listener_digest)
    | let a: _ActionDiscardPreparedAndRestoreCurrent =>
      _matches(current, a.expected_listener_digest)
    | let a: _ActionRollForwardPrepared =>
      _matches(prepared, a.expected_listener_digest)
    end

  fun _matches(claim: (_PairClaim | None), digest: _Bytes): Bool =>
    match claim
    | let c: _PairClaim => _DigestBytes.equal(c.digest, digest)
    else false
    end

class val _PairProposal
  let wire: String
  let recover_msg: _RecoverMsg

  new val create(wire': String, msg: _RecoverMsg) =>
    wire = wire'
    recover_msg = msg

  fun matches(other: _PairProposal): Bool =>
    let a = recover_msg
    let b = other.recover_msg
    (wire == other.wire) and (a.active_epoch == b.active_epoch) and
      _DigestBytes.equal(a.cluster_id, b.cluster_id) and
      _same_action(a.action, b.action)

  fun _same_action(a: _RecoveryAction, b: _RecoveryAction): Bool =>
    match (a, b)
    | (_ActionFresh, _ActionFresh)
    | (_ActionDiscardPreparedAndFresh, _ActionDiscardPreparedAndFresh) => true
    | (let x: _ActionRestoreCurrent, let y: _ActionRestoreCurrent) =>
      (x.cp_id == y.cp_id) and (x.position == y.position) and
        (x.commit_epoch == y.commit_epoch) and
        _DigestBytes.equal(
          x.expected_listener_digest, y.expected_listener_digest)
    | (let x: _ActionDiscardPreparedAndRestoreCurrent,
      let y: _ActionDiscardPreparedAndRestoreCurrent)
    =>
      (x.cp_id == y.cp_id) and (x.position == y.position) and
        (x.commit_epoch == y.commit_epoch) and
        _DigestBytes.equal(
          x.expected_listener_digest, y.expected_listener_digest)
    | (let x: _ActionRollForwardPrepared, let y: _ActionRollForwardPrepared) =>
      (x.cp_id == y.cp_id) and (x.position == y.position) and
        (x.commit_epoch == y.commit_epoch) and
        _DigestBytes.equal(
          x.expected_listener_digest, y.expected_listener_digest)
    else false
    end

class val _PairReady
  let accepted: _PairProposal

  new val create(proposal: _PairProposal) => accepted = proposal

primitive _PairAgreement
  fun propose(store: _VerifiedPairStore box, peer: _PairSummary)
    : (_PairProposal | String)
  =>
    if store.spec.role isnt _CoordConnectorRole then
      return _PairStorage._role_error()
    end
    if store.spec.wire_description != peer.wire then
      return "peer / job mismatch"
    end
    let id = store.cluster()
    if not _DigestBytes.equal(id, peer.cluster) then
      return "checkpoint / cluster mismatch"
    end
    let invalid = "checkpoint / inconsistent state"
    let listener =
      try peer.state()?
      else return invalid
      end
    if peer.pending and (peer.epoch != store.floor()) then return invalid end
    let plan =
      match \exhaustive\ store.epoch
      | let _: _UnusedPair =>
        // Raw bootstrap generates a new ID. Both stores already have one.
        if peer.epoch != 0 then return "checkpoint / stale epoch" end
        _RecoveryPlan(id, 1, _ActionFresh)
      | let record: _EpochRecord =>
        let head =
          match store.current
          | let proof: _PairProof =>
            try proof.header as _ImageMeta else return invalid end
          end
        let local = _ConnectorDiskState(record, head)
        match \exhaustive\ _RecoveryPlanner.plan(local, listener)
        | let rej: _PlanReject => return rej.reason
        | let chosen: _RecoveryPlan =>
          if store.pending and
            (not _voted(peer, record.epoch, chosen.action))
          then
            return invalid
          end
          chosen
        end
      end
    if not peer.accepts(plan.action) then return invalid end
    _PairProposal(peer.wire, _RecoverMsg(id, plan.active_epoch, plan.action))

  // The connector creates pair.pending only after the listener
  // durably prepares the next checkpoint.
  // If the connector still has pair.pending, the listener must have
  // a preparation from that epoch.
  fun _voted(peer: _PairSummary, epoch: U64, action: _RecoveryAction): Bool =>
    match action
    | _ActionDiscardPreparedAndFresh
    | let _: _ActionDiscardPreparedAndRestoreCurrent =>
      match peer.prepared
      | let p: _PairClaim => p.meta.commit_epoch == epoch
      else false
      end
    else false
    end

  fun validate(local: _PairSummary, message: _PairProposal): (String | None) =>
    let msg = message.recover_msg
    if not _DigestBytes.equal(msg.cluster_id, local.cluster) then
      return "checkpoint / cluster mismatch"
    end
    let invalid = "checkpoint / inconsistent state"
    if not msg.valid() then return invalid end
    let state =
      try local.state()?
      else return invalid
      end
    let same = local.wire == message.wire
    match \exhaustive\ _RecoveryPlanner.validate_listener(state, same, msg)
    | let rej: _PlanReject => rej.reason
    | let action: _RecoveryAction =>
      if not local.accepts(action) then invalid end
    end
