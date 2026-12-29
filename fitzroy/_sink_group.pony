use net = "net"

type _LocalSink is (_Sink | _SinkGroup)
type _PlainWriter is (_Writer | _SinkGroup)

primitive _OpenOutputs
  fun apply(owner: _SinkOwner, auth: net.TCPConnectAuth, config: _Endpoints)
    : _LocalSink
  =>
    if config.extra.size() == 0 then _Sink(owner, auth, config)
    else _SinkGroup(owner, auth, config)
    end

primitive _DispatchOutput
  fun apply(
    sink: _PlainWriter,
    output: (_SinkBuffers | _Batch),
    source: _Written)
  =>
    match (sink, output)
    | (let writer: _Writer, let chunks: _SinkBuffers) =>
      writer.write(chunks, source)
    | (let group: _SinkGroup, let batch: _Batch) =>
      group.send_all(batch, source)
    else _Unreachable()
    end

// The sink reports each connection, successful write and drain once.
// Only a complete phase can release the next operation.
class _SinkProgress
  let _size: USize
  var _remaining: USize
  var _draining: Bool = false
  var _stopped: Bool = false

  new create(size: USize) =>
    _size = size
    _remaining = size

  fun stopped(): Bool => _stopped

  fun ref begin(writes: USize) =>
    if (_remaining != 0) or (writes == 0) or (writes > _size) or _draining then
      _Unreachable()
    end
    _remaining = writes

  fun ref drain() =>
    begin(_size)
    _draining = true

  fun ref complete(): Bool =>
    if _stopped then return false end
    if _remaining == 0 then _Unreachable() end
    _remaining = _remaining - 1
    if _remaining != 0 then return false end
    if _draining then _stopped = true end
    true

  fun ref stop(): Bool =>
    if _stopped then return false end
    _stopped = true
    true

actor _SinkMember is _SinkOwner
  let _group: _SinkGroup
  let _number: USize

  new create(group: _SinkGroup, number: USize) =>
    _group = group
    _number = number

  be connected() => _group.connected()
  be drained() => _group.drained()
  be failed(reason: String) => _group.failed(_number, reason)

actor _SinkGroup is _Written
  let _owner: _SinkOwner
  embed _members: Array[_Sink]
  embed _progress: _SinkProgress
  var _source: (_Written | None) = None

  new create(owner: _SinkOwner, auth: net.TCPConnectAuth, config: _Endpoints) =>
    _owner = owner
    let count = config.extra.size() + 1
    _progress = _SinkProgress(count)
    _members = Array[_Sink](count)
    _members.push(_Sink(_SinkMember(this, 1), auth, config))
    for (host, port) in config.extra.values() do
      let member = _SinkMember(this, _members.size() + 1)
      _members.push(_Sink.at(member, auth, host, port))
    end

  be connected() =>
    if _progress.complete() then _owner.connected() end

  be send_all(batch: _Batch, source: _Written) =>
    if _progress.stopped() then return end
    if batch.slots.size() != _members.size() then _Unreachable() end
    _source = source
    _progress.begin(batch.writes)
    try
      for (index, chunks) in batch.slots.pairs() do
        if chunks.size() > 0 then _members(index)?.write(chunks, this) end
      end
    else _Unreachable()
    end

  be written() =>
    if not _progress.complete() then return end
    match _source = None
    | let source: _Written => source.written()
    else _Unreachable()
    end

  be drain(count: U64) =>
    if _progress.stopped() then return end
    _progress.drain()
    for sink in _members.values() do sink.drain(count) end

  be drained() =>
    if _progress.complete() then _owner.drained() end

  be failed(number: USize, reason: String) =>
    if _stop() then _owner.failed(_Outputs._label(number, reason)) end

  be dispose() => _stop()

  fun ref _stop(): Bool =>
    if not _progress.stop() then return false end
    _source = None
    for sink in _members.values() do sink.dispose() end
    true
