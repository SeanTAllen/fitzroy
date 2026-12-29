// Keep iterator pulls off the peer actor so it can report progress
// during an expansion with many output records.
actor _Suffix
  let _peer: _Receive
  let _head: _Inbound
  embed _driver: _Driver
  let _sink: _LocalSink
  var _stopped: Bool = false

  new create(peer: _Receive, head: _Inbound iso, sink: _LocalSink) =>
    _peer = peer
    _head = consume head
    _driver = _Driver(_head)
    _sink = sink

  be entity_count_query(client: _StatusClient) =>
    client.entities(_driver.key_counts())

  be process(data: _Bytes) =>
    if not _stopped then _dispatch(_driver.start(data)) end

  be written() =>
    if (not _stopped) and _driver.written() then _advance() end

  be _resume() =>
    if not _stopped then _dispatch(_driver.resume()) end

  fun ref _dispatch(action: _Action) =>
    match \exhaustive\ action
    | let output: (_SinkBuffers | _Batch) =>
      _DispatchOutput(_sink, output, this)
    | let reason: String =>
      _stopped = true
      _peer.failed(reason)
    | None => _advance()
    end

  fun ref _advance() =>
    if _driver.pending() then _resume()
    else _peer.completed(_driver.records(), _head.original_frame())
    end

  be dispose() => _stopped = true
