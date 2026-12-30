use net = "net"
use time = "time"

actor _Receive is
  (net.TCPConnectionActor & net.ServerLifecycleEventReceiver & _Peer[_Message])
  let _owner: _Accept
  let _auth: net.TCPConnectAuth
  let _job: _PlainJob
  var _env: (Env | None) = None
  var _merged: (_MergeSuffix | None) = None
  var _combined: U64 = 0
  embed _link: _Link[_Control, _Message]
  embed _replies: _Replies
  var _head: (_Inbound iso | _MergeHeads iso | None)
  var _sink: (_LocalSink | None) = None
  var _suffix: (_Suffix | None) = None

  new create(
    owner: _Accept,
    root: AmbientAuth,
    fd: U32,
    job: _Job,
    head: _Inbound iso)
  =>
    _owner = owner
    _auth = net.TCPConnectAuth(root)
    _job = job
    _head = consume head
    _link = _Link[_Control, _Message](_V1LinkCodec(job), this)
    _replies = _Replies(job.routes.one_per_frame(job.routes.preferred()))
    let auth = net.TCPServerAuth(net.TCPListenAuth(root))
    _link.socket = net.TCPConnection.server(auth, fd, this, this)

  new merged(
    owner: _Accept,
    env: Env,
    fd: U32,
    job: _MergeJob,
    heads: _MergeHeads iso)
  =>
    _owner = owner
    _env = env
    _auth = net.TCPConnectAuth(env.root)
    _job = job
    _head = consume heads
    _link = _Link[_Control, _Message](_V1LinkCodec(job), this)
    _replies = _Replies(job.cut.one_per_frame, true, job.left_limit > 1)
    let auth = net.TCPServerAuth(net.TCPListenAuth(env.root))
    _link.socket = net.TCPConnection.server(auth, fd, this, this)

  be entity_count_query(client: _StatusClient) =>
    match _merged
    | let merge: _MergeSuffix =>
      if _link.stopped then client.dispose()
      else merge.query(client, _EntityCountQuery)
      end
      return
    end
    match \exhaustive\ _suffix
    | let suffix: _Suffix => suffix.entity_count_query(client)
    | None => client.entities(None)
    end

  be merge_query(
    client: _StatusClient,
    request: (_ClusterQuery | _SourceIdsQuery))
  =>
    if _link.stopped then
      client.dispose()
      return
    end
    match _merged
    | let merge: _MergeSuffix => merge.query(client, request)
    else
      match \exhaustive\ request
      | _ClusterQuery => client.reply(_Uninitialized, true)
      | _SourceIdsQuery => client.sources(None)
      end
    end

  fun ref _connection(): net.TCPConnection => _link.socket

  fun ref _on_start_failure(reason: net.StartFailureReason) =>
    fail("peer / accept failed")

  fun ref _on_started() =>
    try _link.signal(_Hello)? else fail("peer / write failed") end

  fun ref _on_received(data: Array[U8] iso): net.ReadAction =>
    _link.receive(consume data, this)

  fun ref _on_send_accepted(
    token: net.SendToken,
    data: (ByteSeq | ByteSeqIter))
  =>
    _link.accepted(token)
    if _replies.accepted() is _StartRight then
      match _merged
      | let pair: _MergeSuffix => pair.start()
      else _Unreachable()
      end
    end

  fun ref _on_sent(token: net.SendToken) => _link.sent(token, this)
  fun ref _on_unthrottled() => _link.flush(this)

  fun readable(): Bool => _replies.readable()
  fun defer_drain(): Bool => _replies.defer_drain()

  fun ref received(message: _Message, bytes: _Bytes) ? =>
    match \exhaustive\ _replies.received(message)?
    | _Data =>
      _link.wait.start(_link, 10)
      match _merged
      | let pair: _MergeSuffix => pair.frame(_LeftInput, bytes)
      else (_suffix as _Suffix).process(bytes)
      end
    | let action: _ReplyAction => _apply(action)?
    end

  be connected() =>
    if _link.stopped then return end
    try _apply(_replies.connected()?)?
    else fail("peer / write failed")
    end

  be completed(seq: U64, frame: U64) =>
    if _link.stopped then return end
    try
      let action = _replies.completed(seq, frame, _link)?
      _link.wait.cancel(_link)
      _apply(action)?
    else fail("peer / invalid completion")
    end

  be released() =>
    if _link.stopped then return end
    try
      _link.wait.cancel(_link)
      _apply(_replies.released(_link.idle())?)?
    else fail("peer / invalid frame completion")
    end

  be right_ready() =>
    if not _link.stopped then _owner.started() end

  be merged_drain(combined: U64) =>
    if _link.stopped then return end
    _combined = combined
    _link.wait.cancel(_link)
    try _apply(_replies.drained(_link.idle(), _link.refused())?)?
    else fail("peer / write failed")
    end

  be drained() =>
    if _link.stopped then return end
    try _apply(_replies.drained(_link.idle())?)?
    else fail("peer / write failed")
    end

  fun ref sent() =>
    try _apply(_replies.sent())?
    else fail("peer / unexpected completion")
    end

  // A completion can run inside send(). Offer the next message after
  // the current send returns.
  be _next(message: _Control) =>
    if _link.stopped then return end
    try _link.signal(message)? else fail("peer / write failed") end

  fun ref _apply(action: _ReplyAction) ? =>
    let seq = _replies.counts.sequence
    match \exhaustive\ action
    | _Mismatch => fail("peer / job mismatch")
    | _OpenSink =>
      match (_job, _head = None)
      | (let job: _Job, let head: _Inbound iso) =>
        let sink = _OpenOutputs(this, _auth, job.endpoints)
        _sink = sink
        _suffix = _Suffix(this, consume head, sink)
      | (let job: _MergeJob, let heads: _MergeHeads iso) =>
        _merged = _MergeSuffix(_env as Env, this, job, consume heads)
      else error
      end
    | _Ready => _link.signal(_Ready)?
    | _Started =>
      match _merged
      | let pair: _MergeSuffix => pair.left_bound()
      else _owner.started()
      end
    | _BothBound => _link.signal(_BothBound)?
    | _End =>
      match _merged
      | let pair: _MergeSuffix =>
        _link.wait.start(_link, 10)
        pair.finish(_replies.count)
      else
        _owner.draining()
        (_sink as _LocalSink).drain(_replies.count)
      end
    | _WaitValue => _link.wait.start(_link, 30)
    | _CloseFrame =>
      _link.wait.start(_link, 30)
      (_merged as _MergeSuffix).close_frame(seq, _replies.counts.last_frame())
    | _ScheduleClosed =>
      _next((_FrameClosed, seq, _replies.counts.last_frame()))
    | _Joining => _link.signal((_Joining, seq, _replies.count))?
    | _ReplaceJoining =>
      _link.replace_heartbeat((_Drained, seq, _replies.count))?
    | _Busy => _link.signal((_Busy, seq))?
    | _ReplaceBusy => _link.replace_heartbeat((_Credit, seq))?
    | _ScheduleCredit => _next((_Credit, seq))
    | _Credit => _link.signal((_Credit, seq))?
    | _ScheduleDrained => _next((_Drained, seq, _replies.count))
    | _Drained => _link.signal((_Drained, seq, _replies.count))?
    | _WaitConfirm => _link.wait.start(_link, 30)
    | _ClosePeer =>
      _link.wait.start(_link, 30)
      _link.socket.close()
    | None => None
    end

  be expired(timer: time.Timer tag, fired: Bool) =>
    if not _link.timeout(timer, fired, this) then return end
    try
      let action = _replies.tick(_link.idle())?
      _link.wait.start(_link, 10)
      _apply(action)?
    else fail("peer / deadline exceeded")
    end

  fun ref _on_closed() =>
    if _link.stopped then return end
    if _link.finish() and _replies.confirmed() then
      _owner.finished(if _merged is None then _replies.count else _combined end)
    else
      _stop()
      _owner.failed("peer / connection lost")
    end

  fun ref _stop() =>
    _link.abort()
    match _sink
    | let sink: _LocalSink => sink.dispose()
    end
    match _merged
    | let pair: _MergeSuffix => pair.dispose()
    end
    match _suffix
    | let suffix: _Suffix => suffix.dispose()
    end

  be failed(reason: String) => fail(reason)

  fun ref fail(reason: String) =>
    if _link.stopped then return end
    _stop()
    _owner.failed(reason)

  be dispose() => _stop()
