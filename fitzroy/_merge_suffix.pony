use net = "net"

// Either input client can connect before the other port binds.
class _MergeStart
  var _client: Bool = false
  var _bound: Bool = false

  fun ref client(): Bool =>
    _client = true
    _bound

  fun ref bound(): Bool =>
    _bound = true
    _client

actor _MergeSuffix is (_SinkOwner & _MergePump)
  let _env: Env
  let _peer: _Receive
  let _sink: _LocalSink
  let _left: _RemoteHead
  let _left_first: Bool
  embed _right: _MergePort
  embed _turns: _MergeTurns
  var _remote_count: U64 = 0
  var _total: U64 = 0
  var _scheduled: Bool = false
  var _failed: Bool = false
  var _stopped: Bool = false

  new create(
    env: Env,
    peer: _Receive,
    job: _MergeJob,
    heads: _MergeHeads iso)
  =>
    _env = env
    _peer = peer
    _right = _MergePort(job.right)
    _left_first = (job.endpoints.port != 0) and (job.right.port == 0)
    let pair: _MergeHeads = consume heads
    _left = pair.left
    _turns = _MergeTurns(_left, pair.right)
    _sink = _OpenOutputs(this, net.TCPConnectAuth(env.root), job.endpoints)

  be query(client: _StatusClient, request: _WorkerQuery) =>
    // After the sink drains the peer still has to confirm completion.
    if _failed then
      client.dispose()
      return
    end
    match \exhaustive\ request
    | _ClusterQuery =>
      client.reply(_turns.status(_right.gate.both_bound()), true)
    | _SourceIdsQuery =>
      if _right.port is None then client.sources(None)
      else client.sources((_right.config.source, false))
      end
    | _EntityCountQuery => client.entities(_turns.key_counts())
    end

  be connected() =>
    if _stopped then return end
    if _left_first then _peer.connected() else _listen() end

  fun ref _listen() =>
    _right.listener =
      _MergeListener(this, _env.root, _RightInput, _right.config)

  be left_bound() =>
    if _stopped then return end
    if _left_first then _listen() else _peer.connected() end

  be bound(side: _InputSide, port: String) =>
    if _stopped then return end
    _right.port = port
    _right.gate.bound(side)
    _env.out.print("listening " + _right.config.host + " " + port)
    _env.out.flush()
    _peer.connected()

  be start() =>
    if _stopped then return end
    _right.gate.bound(_LeftInput)
    _start_ready()

  be started(side: _InputSide, source: _MergeSource) =>
    if _stopped then return end
    _right.source = source
    _right.gate.started()
    _start_ready()

  fun ref _start_ready() =>
    if _right.gate.ready() then
      _peer.right_ready()
      _right.start(_env, _RightInput)
    end

  be frame(side: _InputSide, data: _Bytes) =>
    if _stopped then return end
    _turns.offer(side, data)
    _pump()

  be ended(side: _InputSide) =>
    if _stopped then return end
    _turns.finish(side)
    _pump()

  be close_frame(seq: U64, frame': U64) =>
    if _stopped then return end
    if not _left.finish(seq, frame') then
      _fail("peer / invalid frame boundary")
      return
    end
    _turns.release()
    _peer.released()
    _pump()

  be finish(count: U64) =>
    if _stopped then return end
    _remote_count = count
    _turns.finish(_LeftInput)
    _pump()

  be written() =>
    if (not _stopped) and _turns.written() then _pump() end

  fun ref _pump() =>
    if not _scheduled then _advance(_turns, _sink) end

  fun ref _schedule() =>
    _scheduled = true
    _resume()

  be _resume() =>
    _scheduled = false
    if not _stopped then _pump() end

  fun ref _credit(side: _InputSide) =>
    if side is _RightInput then _right.credit()
    else
      if _left.expanding() then _turns.reserve() end
      _peer.completed(_left.sequence, _left.original_frame())
    end

  fun ref _drain() =>
    // A filter can discard left frames before transfer.
    try
      _total = _remote_count +? (_turns.records() -? _left.sequence)
      _sink.drain(_total)
    else _fail("input / record count overflow")
    end

  be drained() =>
    if _stopped then return end
    _stopped = true
    _peer.merged_drain(_total)

  be failed(reason: String) => _fail(reason)

  fun ref _fail(reason: String) =>
    if _stopped then return end
    _stop()
    _peer.failed(reason)

  be dispose() => _stop()

  fun ref _stop() =>
    _stopped = true
    _failed = true
    _right.abort()
    _sink.dispose()
