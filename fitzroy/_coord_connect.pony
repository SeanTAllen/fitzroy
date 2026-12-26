use net = "net"
use time = "time"

type _CoordLink is _Link[_CoordControl, _CoordMessage]

primitive _CoordTimeout
  // A late connection can leave less than one heartbeat interval on
  // the setup clock. The link bounds the greeting and the peer reply.
  fun greeting(owner: _RecoveryOwner, disk: _ListenerDiskState): _CoordHello =>
    owner.suspend_startup()
    _CoordHello(disk)

  fun request(
    link: _CoordLink,
    requests: _CoordRequests,
    peer: _Peer[_CoordMessage],
    timer: time.Timer tag,
    fired: Bool)
    : _CoordRequestAction ?
  =>
    if link.timeout(timer, fired, peer) then
      let action = requests.tick(link.idle())?
      link.wait.start(link, 10)
      action
    end

  fun reply(
    link: _CoordLink,
    replies: _CoordReplies,
    peer: _Peer[_CoordMessage],
    timer: time.Timer tag,
    fired: Bool)
    : _CoordReplyAction ?
  =>
    if link.timeout(timer, fired, peer) then
      let action = replies.tick(link.idle())?
      link.wait.start(link, 10)
      action
    end

actor _CoordConnect is
  (net.TCPConnectionActor & net.ClientLifecycleEventReceiver & _Writer
    & _Peer[_CoordMessage])
  let _run: _Run
  embed _link: _CoordLink
  embed _requests: _CoordRequests = _CoordRequests
  var _session: (_ConnectorSession iso | None)
  var _source: (_Written | None) = None
  var _checkpoint: (_ReplaySource | None) = None

  new create(
    run: _Run,
    auth: net.TCPConnectAuth,
    job: _CoordinatedJob,
    port: U16,
    session: _ConnectorSession iso)
  =>
    _run = run
    _session = consume session
    _link = _CoordLink(_CoordLinkCodec(job), this)
    _link.socket =
      net.TCPConnection.client(auth, "127.0.0.1", port.string(), "", this, this)

  fun ref _take_session(): _ConnectorSession iso^ ? =>
    match _session = None
    | let session: _ConnectorSession iso => consume session
    else error
    end

  fun ref _connection(): net.TCPConnection => _link.socket

  fun ref _on_connection_failure(reason: net.ConnectionFailureReason) =>
    fail("peer / connection failed")

  fun ref _on_received(data: Array[U8] iso): net.ReadAction =>
    _link.receive(consume data, this)

  fun ref _on_send_accepted(
    token: net.SendToken,
    data: (ByteSeq | ByteSeqIter))
  =>
    _link.accepted(token)
    _requests.accepted()

  fun ref _on_sent(token: net.SendToken) => _link.sent(token, this)
  fun ref _on_unthrottled() => _link.flush(this)

  fun readable(): Bool => _requests.readable()
  fun defer_drain(): Bool => false

  fun ref received(message: _CoordMessage, bytes: _Bytes) ? =>
    _apply(_requests.received(message)?)?

  fun ref sent() =>
    try _apply(_requests.sent()?)?
    else fail("peer / unexpected completion")
    end

  fun ref _apply(action: _CoordRequestAction) ? =>
    match \exhaustive\ action
    | let plan: _CoordReqPlan =>
      _run.suspend_startup()
      _link.wait.start(_link, 10)
      _plan(plan.state)?
    | let send: _CoordReqSend => _link.signal(send.control)?
    | let replace: _CoordReqReplace => _link.replace_heartbeat(replace.control)?
    | let schedule: _CoordReqSchedule => _next(schedule.control)
    | let confirm: _CoordReqConfirm =>
      _link.wait.cancel(_link)
      _next(confirm.control)
    | let ready: _CoordReqPreparedReady =>
      _link.wait.start(_link, 10)
      (_checkpoint as _ReplaySource).downstream_prepared(
        ready.cp_id, ready.digest)
    | let done: _CoordReqCommittedDone =>
      _link.wait.cancel(_link)
      ((_checkpoint = None) as _ReplaySource).downstream_committed(done.cp_id)
    | let reject: _CoordReqRemoteReject => fail(reject.reason)
    | _CoordReqOpenInput =>
      _link.wait.cancel(_link)
      let session = _take_session()?
      match session.confirm_peer_ready()
      | let err: String =>
        session.dispose()
        fail(err)
      else _run.recovered(consume session)
      end
    | _CoordReqStarted => _run.started()
    | _CoordReqSilence => _link.wait.start(_link, 30)
    | _CoordReqRelease =>
      _link.wait.cancel(_link)
      ((_source = None) as _Written).written()
    | _CoordReqWaitDrain => _link.wait.start(_link, 60)
    | _CoordReqClosePeer | let _: _CoordReqCloseAfterReject =>
      _link.wait.start(_link, 30)
      _link.socket.close()
    | None => None
    end

  fun ref _plan(state: _ListenerDiskState) ? =>
    let session = _take_session()?
    let result = session.begin_plan(state)
    _session = consume session
    match \exhaustive\ result
    | let _: _ConnPlanReady => _publish()?
    | let _: _ConnPlanRestoring => _restore()
    | let reject: _PlanReject => _reject(reject.reason)?
    | let err: String => _reject(err)?
    end

  be _restore() =>
    if _link.stopped then return end
    try
      let session = _take_session()?
      let result = session.step_restore()
      _session = consume session
      match \exhaustive\ result
      | _StepProgress => _restore()
      | _StepDone => _publish()?
      | let err: String => _reject(err)?
      end
    else fail("peer / recovery failed")
    end

  fun ref _publish() ? =>
    let session = _take_session()?
    let result = session.persist_handshake_epoch()
    _session = consume session
    _link.wait.cancel(_link)
    match \exhaustive\ result
    | let msg: _RecoverMsg => _apply(_requests.plan_ready(msg, _link)?)?
    | let err: String => _reject(err)?
    end

  fun ref _reject(reason: String) ? =>
    _link.wait.cancel(_link)
    _apply(_requests.plan_rejected(reason, _link)?)?

  // A completion can arrive inside send(). Defer the next offer.
  be _next(control: _CoordControl) =>
    if _link.stopped then return end
    try _link.signal(control)? else fail("peer / write failed") end

  be input_ready() =>
    if _link.stopped then return end
    try _apply(_requests.ready()?)? else fail("peer / write failed") end

  be write(output: Array[ByteSeq] val, source: _Written) =>
    if _link.stopped then return end
    try
      _requests.write()?
      _source = source
      _link.offer(output)?
    else fail("peer / write failed")
    end

  be prepare(cp_id: U64, pos: U64, source: _ReplaySource) =>
    if _link.stopped then return end
    _checkpoint = source
    try _apply(_requests.prepare(cp_id, pos)?)?
    else fail("peer / prepare failed")
    end

  be local_committed() =>
    if _link.stopped then return end
    _link.wait.cancel(_link)
    try _apply(_requests.local_committed(_link)?)?
    else fail("peer / commit failed")
    end

  be drain(count: U64) =>
    if _link.stopped then return end
    try _apply(_requests.drain(count)?)? else fail("peer / write failed") end

  be expired(timer: time.Timer tag, fired: Bool) =>
    try _apply(_CoordTimeout.request(_link, _requests, this, timer, fired)?)?
    else fail("peer / deadline exceeded")
    end

  fun ref _on_closed() =>
    if _link.stopped then return end
    if _link.finish() and _requests.confirmed() then _run.drained()
    else _failed("peer / connection lost")
    end

  fun ref _release() =>
    match _session = None
    | let session: _ConnectorSession iso => session.dispose()
    end

  fun ref _failed(reason: String) =>
    _release()
    match _requests.reject_reason()
    | let message: String => _run.failed(message)
    else _run.failed(reason)
    end

  fun ref fail(reason: String) =>
    if _link.stopped then return end
    _link.abort()
    _failed(reason)

  be dispose() =>
    _link.abort()
    _release()
