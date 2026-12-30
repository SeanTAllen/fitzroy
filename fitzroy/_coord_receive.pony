use net = "net"
use time = "time"

actor _CoordReceive is
  (net.TCPConnectionActor & net.ServerLifecycleEventReceiver
    & _Peer[_CoordMessage])
  let _owner: _Accept
  let _auth: net.TCPConnectAuth
  let _job: _CoordinatedJob
  embed _link: _CoordLink
  embed _replies: _CoordReplies
  let _state: (_ListenerDiskState | String)
  let _suffix: _CoordSuffix

  new create(
    owner: _Accept,
    root: AmbientAuth,
    fd: U32,
    job: _CoordinatedJob,
    session: _ListenerSession iso)
  =>
    _owner = owner
    _auth = net.TCPConnectAuth(root)
    _job = job
    _state = session.disk_state()
    _suffix = _CoordSuffix(this, consume session)
    _link = _CoordLink(_CoordLinkCodec(job), this)
    _replies = _CoordReplies(job.routes.one_per_frame(job.cut_index))
    let auth = net.TCPServerAuth(net.TCPListenAuth(root))
    _link.socket = net.TCPConnection.server(auth, fd, this, this)

  fun ref _connection(): net.TCPConnection => _link.socket

  fun ref _on_start_failure(reason: net.StartFailureReason) =>
    fail("peer / accept failed")

  be entity_count_query(client: _StatusClient) =>
    if _link.stopped then client.dispose()
    else _suffix.entity_count_query(client)
    end

  fun ref _on_started() =>
    try
      match \exhaustive\ _state
      | let disk: _ListenerDiskState =>
        _link.signal(_CoordTimeout.greeting(_owner, disk))?
      | let err: String => fail(err)
      end
    else fail("peer / write failed")
    end

  fun ref _on_received(data: Array[U8] iso): net.ReadAction =>
    _link.receive(consume data, this)

  fun ref _on_send_accepted(
    token: net.SendToken,
    data: (ByteSeq | ByteSeqIter))
  =>
    _link.accepted(token)
    _replies.accepted()

  fun ref _on_sent(token: net.SendToken) => _link.sent(token, this)
  fun ref _on_unthrottled() => _link.flush(this)

  fun readable(): Bool => _replies.readable()
  fun defer_drain(): Bool => _replies.defer_drain()

  fun ref received(message: _CoordMessage, bytes: _Bytes) ? =>
    match \exhaustive\ _replies.received(message)?
    | _CoordData =>
      _link.wait.start(_link, 10)
      _suffix.process(bytes)
    | let action: _CoordReplyAction => _apply(action)?
    end

  fun ref sent() =>
    try _apply(_replies.sent()?)?
    else fail("peer / unexpected completion")
    end

  fun ref _apply(action: _CoordReplyAction) ? =>
    match \exhaustive\ action
    | let validate: _CoordRepValidate =>
      _link.wait.cancel(_link)
      _replies.start_recovery()?
      _link.wait.start(_link, 10)
      _suffix.recover_state(validate.msg)
    | let send: _CoordRepSend => _link.signal(send.control)?
    | let replace: _CoordRepReplace => _link.replace_heartbeat(replace.control)?
    | let schedule: _CoordRepSchedule => _next(schedule.control)
    | let prepare': _CoordRepPrepare =>
      _link.wait.start(_link, 10)
      _suffix.prepare(prepare'.cp_id, prepare'.position)
    | let commit: _CoordRepCommit =>
      _link.wait.start(_link, 10)
      _suffix.commit(commit.cp_id)
    | let reject: _CoordRepRemoteReject => fail(reject.reason)
    | _CoordRepPeerBusy | _CoordRepSilence | _CoordRepWaitConfirm =>
      _link.wait.start(_link, 30)
    | _CoordRepOpenSink =>
      // Keep sending progress until the sink connects.
      _owner.opening_sink()
      _suffix.open_sink(_auth, _job.endpoints)
    | _CoordRepStarted => _owner.started()
    | _CoordRepEnd =>
      _owner.draining()
      _suffix.drain(_replies.count)
    | _CoordRepClosePeer | let _: _CoordRepCloseAfterReject =>
      _link.wait.start(_link, 30)
      _link.socket.close()
    | None => None
    end

  be restored() =>
    if _link.stopped then return end
    try _apply(_replies.restored()?)?
    else fail("peer / recovery failed")
    end

  be rejected(reason: String) =>
    if _link.stopped then return end
    _link.wait.cancel(_link)
    try _apply(_replies.reject(reason, _link)?)?
    else fail(reason)
    end

  be connected() =>
    if _link.stopped then return end
    _link.wait.cancel(_link)
    try _apply(_replies.connected(_link)?)?
    else fail("peer / write failed")
    end

  be _next(control: _CoordControl) =>
    if _link.stopped then return end
    try _link.signal(control)? else fail("peer / write failed") end

  be completed(seq: U64, frame: U64) =>
    if _link.stopped then return end
    _link.wait.cancel(_link)
    try _apply(_replies.completed(seq, frame, _link)?)?
    else fail("peer / invalid completion")
    end

  be prepared(cp_id: U64, digest: _Bytes) =>
    if _link.stopped then return end
    _link.wait.cancel(_link)
    try _apply(_replies.prepared(cp_id, digest, _link)?)?
    else fail("peer / prepare failed")
    end

  be committed(cp_id: U64) =>
    if _link.stopped then return end
    _link.wait.cancel(_link)
    try _apply(_replies.committed(cp_id, _link)?)?
    else fail("peer / commit failed")
    end

  be drained() =>
    if _link.stopped then return end
    try _apply(_replies.drained(_link.idle())?)?
    else fail("peer / write failed")
    end

  be expired(timer: time.Timer tag, fired: Bool) =>
    try _apply(_CoordTimeout.reply(_link, _replies, this, timer, fired)?)?
    else fail("peer / deadline exceeded")
    end

  fun ref _on_closed() =>
    if _link.stopped then return end
    if _link.finish() and _replies.confirmed() then
      _suffix.release_store()
    else
      _failed("peer / connection lost")
    end

  be store_released() => _owner.finished(_replies.count)

  fun ref _stop() =>
    _link.abort()
    _suffix.dispose()

  be failed(reason: String) => fail(reason)

  fun ref _failed(reason: String) =>
    _stop()
    match _replies.reject_reason()
    | let message: String => _owner.failed(message)
    else _owner.failed(reason)
    end

  fun ref fail(reason: String) =>
    if not _link.stopped then _failed(reason) end

  be dispose() => _stop()
