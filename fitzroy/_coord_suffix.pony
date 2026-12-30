use net = "net"

// Restore directly in the actor that runs the suffix. Sending an entire
// restored table to a new actor would trace every entry in one turn.
actor _CoordSuffix
  let _peer: _CoordReceive
  let _session: _ListenerSession
  var _sink: (_Sink | None) = None
  var _stopped: Bool = false

  new create(peer: _CoordReceive, session: _ListenerSession iso) =>
    _peer = peer
    _session = consume session

  be entity_count_query(client: _StatusClient) =>
    if _stopped then client.dispose()
    else client.entities(_session.key_counts())
    end

  be recover_state(msg: _RecoverMsg) =>
    if _stopped then return end
    match \exhaustive\ _session.begin_recovery(msg)
    | let reject: _PlanReject => _peer.rejected(reject.reason)
    | let err: String => _peer.rejected(err)
    | let _: _ListRecoveryReady => _peer.restored()
    | let _: _ListRecoveryRestoring => _restore()
    end

  be _restore() =>
    if _stopped then return end
    match \exhaustive\ _session.step_restore()
    | _StepProgress => _restore()
    | _StepDone => _peer.restored()
    | let err: String => _peer.rejected(err)
    end

  be open_sink(auth: net.TCPConnectAuth, config: _Endpoints) =>
    if _stopped then return end
    _session.before_sink()
    _sink = _Sink(this, auth, config)

  be connected() =>
    if _stopped then return end
    match _session.persist_epoch()
    | let reason: String => _fail(reason)
    else _peer.connected()
    end

  be failed(reason: String) =>
    if not _stopped then _fail(reason) end

  be drained() =>
    if not _stopped then _peer.drained() end

  be process(data: _Bytes) =>
    if not _stopped then _dispatch(_session.driver_start(data)) end

  be written() =>
    if (not _stopped) and _session.driver_written() then _advance() end

  be _resume() =>
    if not _stopped then _dispatch(_session.driver_resume()) end

  fun ref _dispatch(action: _Action) =>
    match \exhaustive\ action
    | let _: _Batch => _Unreachable()
    | let output: Array[ByteSeq] val =>
      match _sink
      | let sink: _Sink => sink.write(output, this)
      else _Unreachable()
      end
    | let reason: String => _fail(reason)
    | None => _advance()
    end

  fun ref _advance() =>
    if _session.driver_pending() then _resume()
    else _peer.completed(_session.completed(), _session.original_frame())
    end

  be prepare(cp_id: U64, pos: U64) =>
    if _stopped then return end
    match \exhaustive\ _session.begin_prepare(cp_id, pos)
    | None => _step()
    | _DriverBusy => _fail("checkpoint / write / driver busy")
    | let reason: String => _fail(reason)
    end

  be _step() =>
    if _stopped then return end
    match \exhaustive\ _session.step_prepare()
    | _StepProgress => _step()
    | (let id: U64, let digest: _Bytes) => _peer.prepared(id, digest)
    | let reason: String => _fail(reason)
    end

  be commit(cp_id: U64) =>
    if _stopped then return end
    match _session.commit_prepared(cp_id)
    | let reason: String => _fail(reason)
    else _peer.committed(cp_id)
    end

  be drain(count: U64) =>
    if _stopped then return end
    match _session.driver_close()
    | let reason: String => _fail(reason)
    else
      match _sink
      | let sink: _Sink => sink.drain(count)
      else _Unreachable()
      end
    end

  be release_store() =>
    if _stopped then return end
    _stop()
    _peer.store_released()

  fun ref _fail(reason: String) =>
    _stop()
    _peer.failed(reason)

  fun ref _stop() =>
    if _stopped then return end
    _stopped = true
    _session.dispose()
    match _sink = None
    | let sink: _Sink => sink.dispose()
    end

  be dispose() => _stop()
