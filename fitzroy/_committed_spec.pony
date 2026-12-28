use buffered = "buffered"
use m = "msgpack"

class val _CommittedSpec
  let replay: _CheckpointSpec
  let receiver: _Bytes
  let schema: String
  let description: String
  let spec_digest: _Bytes

  new val create(replay': _CheckpointSpec, receiver': _Bytes, schema': String) ?
  =>
    if (replay'.stream_id.size() == 0) or (schema'.size() == 0) or
      (not _ClusterIdBytes.valid(receiver'))
    then
      error
    end
    replay = replay'
    receiver = receiver'
    schema = schema'
    // The replay description already binds the stream and application.
    // Addresses, the checkpoint interval and the output quota can
    // change on restart.
    let out: buffered.Writer = buffered.Writer
    m.MessagePackEncoder.array(out, 6)
    m.MessagePackEncoder.uint(out, 1)
    _Describe._bin(out, "committed")?
    m.MessagePackEncoder.uint(out, _ReceiverProtocol.version())
    _Describe._bin(out, replay.description)?
    m.MessagePackEncoder.bin(out, receiver)?
    _Describe._bin(out, schema)?
    if out.size() > _Limits.description() then error end
    description = _Describe._finish(out)
    spec_digest = _DigestBytes.sha256(description)?

  fun binding(lineage: _Bytes): _LedgerBinding ? =>
    _LedgerBinding(receiver, lineage, replay.stream_id, schema)?

  fun bind(): _Driver iso^ =>
    let driver = _bind_at(0)
    driver._seal_restore()
    consume driver

  fun _bind_at(position: U64): _Driver iso^ =>
    replay._bind_at(position where keep_empty = true)
