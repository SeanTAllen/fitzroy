use buffered = "buffered"
use c = "collections"

// Only the encoder produces buffers. A String from an intermediate
// computation is ordinary data, even when it looks like a diagnostic.
interface ref _Step[A: Any val]
  fun ref apply(input: A): (Array[ByteSeq] val | String)

class _Read[A: Any val] is _Step[Array[U8] val]
  let _handler: SourceHandler[A]
  let _dest: _Step[A]

  new create(handler: SourceHandler[A], dest: _Step[A]) =>
    _handler = handler
    _dest = dest

  fun ref apply(input: Array[U8] val): (Array[ByteSeq] val | String) =>
    try _dest(_handler.decode(input)?) else "input / decode failed" end

class _Keyed[A: Any val, B: Any val, S: Any ref] is _Step[A]
  let _stage: _Via[A, B, S]
  let _dest: _Step[B]
  embed _states: c.Map[String, S] = c.Map[String, S]

  new create(stage: _Via[A, B, S], dest: _Step[B]) =>
    _stage = stage
    _dest = dest

  fun ref apply(input: A): (Array[ByteSeq] val | String) =>
    let key = _stage.key(input)
    let computation = _stage.computation()
    let state =
      try _states(key)?
      else
        if _states.size() >= _stage.limit() then
          return _stage.label() + "key limit " + _stage.limit().string()
        end
        _states.insert(key, computation.initial_state())
      end
    try _dest(computation(input, state)?)
    else
      _stage.label() + "computation failed"
    end

class _Write[A: Any val] is _Step[A]
  let _encoder: TCPSinkEncoder[A]

  new create(encoder: TCPSinkEncoder[A]) => _encoder = encoder

  fun ref apply(value: A): (Array[ByteSeq] val | String) =>
    // An encoder can return its own buffers without draining the writer.
    let chunks = _encoder(value, buffered.Writer)
    if chunks.size() > _Limits.buffers() then
      return "output / too many buffers"
    end
    var remaining = _Limits.bytes()
    var empty: USize = 0
    for chunk in chunks.values() do
      if chunk.size() > remaining then return "output / record too large" end
      remaining = remaining - chunk.size()
      if chunk.size() == 0 then empty = empty + 1 end
    end
    if empty == 0 then return chunks end
    let output = recover trn Array[ByteSeq](chunks.size() - empty) end
    for chunk in chunks.values() do
      if chunk.size() > 0 then output.push(chunk) end
    end
    consume output
