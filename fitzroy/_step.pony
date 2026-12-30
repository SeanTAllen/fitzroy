use buffered = "buffered"
use c = "collections"

type _Bytes is Array[U8] val
type _Head is _Step[_Bytes]

primitive _SkipWindow

type _Result is (_SinkBuffers | _Batch | String | _Pending | _SkipWindow)

interface ref _Pending
  fun ref pull(): (_Result | None)

// Only a terminal step produces buffers. A String from an intermediate
// computation is ordinary data, even when it looks like a diagnostic.
interface ref _Step[A: Any val]
  fun key_counts(out: Array[USize] iso): Array[USize] iso^
  fun ref apply(input: A, frame: U64): _Result

class _Read[A: Any val] is _Step[Array[U8] val]
  let _handler: SourceHandler[A]
  let _dest: _Step[A]

  new create(handler: SourceHandler[A], dest: _Step[A]) =>
    _handler = handler
    _dest = dest

  fun key_counts(out: Array[USize] iso): Array[USize] iso^ =>
    _dest.key_counts(consume out)

  fun ref apply(input: Array[U8] val, frame: U64): _Result =>
    try _dest(_handler.decode(input)?, frame) else "input / decode failed" end

class _SlotRevision
  var value: U64 = 0

class _Keyed[A: Any val, B: Any val, S: Any ref]
  is (_Step[A] & _ByKey[A] & _StateSlot)
  let _stage: _Via[A, B, S]
  let _dest: _Step[B]
  embed _states: c.Map[String, S] = c.Map[String, S]
  embed _revision: _SlotRevision = _SlotRevision
  let _bounded_keys: Bool
  let _label: (String | None)
  var _processed: Bool = false

  new create(
    stage: _Via[A, B, S],
    dest: _Step[B],
    cut: (_Cut | None),
    bounded: Bool = false)
  =>
    _bounded_keys = (cut isnt None) or bounded
    _label = _BoundLabel(stage.position(), cut)
    _stage = stage
    _dest = dest

  fun key_counts(out: Array[USize] iso): Array[USize] iso^ =>
    out.push(size())
    _dest.key_counts(consume out)

  fun ref apply(input: A, frame: U64): _Result =>
    selected(input, _stage.key(input), frame)

  fun _prefix(): String =>
    match _label
    | let label: String => label
    else _stage.label()
    end

  fun ref selected(input: A, key: String, frame: U64): _Result =>
    _processed = true
    if _bounded_keys and (key.size() > _Limits.bytes()) then
      return _prefix() + "key too large"
    end
    let computation = _stage.computation()
    let state =
      try _states(key)?
      else
        if _states.size() >= _stage.limit() then
          return _prefix() + "key limit " + _stage.limit().string()
        end
        // A short key can keep the entire receive buffer alive.
        let stored: String val = if _bounded_keys then key.clone() else key end
        _states.insert(stored, computation.initial_state())
      end
    _revision.value = _revision.value + 1
    try _dest(computation(input, state)?, frame)
    else
      _prefix() + "computation failed"
    end

  fun position(): USize => _stage.position()
  fun name(): String => _stage.computation().name()
  fun limit(): USize => _stage.limit()
  fun size(): USize => _states.size()

  fun schema(): (String | _SlotSchemaError) =>
    match _stage.state_codec()
    | let codec: StateCodec[S] =>
      let id = codec.schema()
      if id.size() == 0 then _SlotEmptySchema else id end
    else _SlotMissingCodec
    end

  fun entries(): (_SlotEntries | _SlotMissingCodec) =>
    match _stage.state_codec()
    | let codec: StateCodec[S] => _KeyedEntries[S](_states, codec, _revision)
    else _SlotMissingCodec
    end

  fun ref load(key: String, data: _Bytes): (_SlotLoadError | None) =>
    let codec =
      match _stage.state_codec()
      | let found: StateCodec[S] => found
      else return _SlotMissingCodec
      end
    if _processed then return _SlotOrderError end
    if key.size() > _Limits.bytes() then return _SlotKeyTooLarge end
    if data.size() > _Limits.bytes() then return _SlotValueTooLarge end
    if _stage.collects() and (key != _CollectKey[A].value()) then
      return _SlotDecodeFailed
    end
    if _states.contains(key) then return _SlotDuplicateKey end
    if _states.size() >= _stage.limit() then return _SlotKeyLimit end
    let state =
      try codec.decode(data)?
      else return _SlotDecodeFailed
      end
    _states.insert(key, state)
    _revision.value = _revision.value + 1
    None

class _KeyedEntries[S: Any ref] is _SlotEntries
  let _states: c.Map[String, S] box
  let _codec: StateCodec[S]
  let _revision: _SlotRevision box
  let _expected: U64
  embed _writer: buffered.Writer = buffered.Writer
  let _empty: Array[ByteSeq] val = []
  var _started: Bool = false
  var _index: USize = 0
  var _terminal: (_SlotEntryError | _SlotEnd | None) = None

  new create(
    states: c.Map[String, S] box,
    codec: StateCodec[S],
    revision: _SlotRevision box)
  =>
    _states = states
    _codec = codec
    _revision = revision
    _expected = revision.value

  fun ref next()
    : (String, Array[ByteSeq] val, (_SlotEntryError | _SlotEnd | None))
  =>
    match _terminal
    | let err: _SlotEntryError => return ("", _empty, err)
    end
    if _revision.value != _expected then
      _terminal = _SlotOrderError
      return ("", _empty, _SlotOrderError)
    end
    if _terminal is _SlotEnd then return ("", _empty, _SlotEnd) end
    let i =
      try
        if _started then
          _states.next_index(_index)?
        else
          _states.next_index()?
        end
      else
        _terminal = _SlotEnd
        return ("", _empty, _SlotEnd)
      end
    _started = true
    _index = i
    try
      (let key, let state) = _states.index(i)?
      _encode_entry(key, state)
    else
      _Unreachable()
      ("", _empty, _SlotEnd)
    end

  fun ref _encode_entry(key: String, state: box->S)
    : (String, Array[ByteSeq] val, (_SlotEntryError | _SlotEnd | None))
  =>
    if key.size() > _Limits.bytes() then
      _terminal = _SlotKeyTooLarge
      return ("", _empty, _SlotKeyTooLarge)
    end
    let chunks =
      try _codec.encode(state, _writer)?
      else
        _terminal = _SlotEncodeFailed
        return ("", _empty, _SlotEncodeFailed)
      end
    if _writer.size() > 0 then _writer.done() end
    (_, _, let problem) = _Measure.check(chunks)
    match \exhaustive\ problem
    | None => None
    | _MeasureTooManyBuffers =>
      _terminal = _SlotTooManyBuffers
      return ("", _empty, _SlotTooManyBuffers)
    | _MeasureRecordTooLarge =>
      _terminal = _SlotValueTooLarge
      return ("", _empty, _SlotValueTooLarge)
    end
    (key, chunks, None)

class _Write[A: Any val] is _Step[A]
  let _encoder: TCPSinkEncoder[A]

  new create(encoder: TCPSinkEncoder[A]) => _encoder = encoder

  fun key_counts(out: Array[USize] iso): Array[USize] iso^ =>
    consume out

  fun ref apply(value: A, frame: U64): (Array[ByteSeq] val | String) =>
    // An encoder can return its own buffers without draining the writer.
    _OutputBuffers(_encoder(value, buffered.Writer))

class _CommittedWrite[A: Any val] is _Step[A]
  let _codec: Codec[A]

  new create(codec: Codec[A]) => _codec = codec

  fun key_counts(out: Array[USize] iso): Array[USize] iso^ =>
    consume out

  fun ref apply(value: A, frame: U64): (Array[ByteSeq] val | String) =>
    match \exhaustive\ _EncodeOutput[A](_codec, value)
    | let chunks: Array[ByteSeq] val => _OutputBuffers(chunks)
    | let reason: String => reason
    end

primitive _EncodeOutput
  fun apply[A: Any val](codec: Codec[A], value: A)
    : (Array[ByteSeq] val | String)
  =>
    try codec.encode(value, buffered.Writer)?
    else "output / encode failed"
    end

primitive _OutputBuffers
  fun apply(chunks: Array[ByteSeq] val): (Array[ByteSeq] val | String) =>
    (_, let empty, let failure) = _Measure(chunks, "output")
    match failure
    | let reason: String => return reason
    end
    if empty == 0 then return chunks end
    let output = recover trn Array[ByteSeq](chunks.size() - empty) end
    for chunk in chunks.values() do
      if chunk.size() > 0 then output.push(chunk) end
    end
    consume output

primitive _MeasureTooManyBuffers
primitive _MeasureRecordTooLarge
type _MeasureError is (_MeasureTooManyBuffers | _MeasureRecordTooLarge)

primitive _Measure
  fun check(chunks: Array[ByteSeq] val)
    : (USize, USize, (_MeasureError | None))
  =>
    if chunks.size() > _Limits.buffers() then
      return (0, 0, _MeasureTooManyBuffers)
    end
    var remaining = _Limits.bytes()
    var empty: USize = 0
    var i: USize = 0
    while i < chunks.size() do
      let chunk_size = try chunks(i)?.size() else _Unreachable(); 0 end
      if chunk_size > remaining then
        return (0, 0, _MeasureRecordTooLarge)
      end
      remaining = remaining - chunk_size
      if chunk_size == 0 then empty = empty + 1 end
      i = i + 1
    end
    (_Limits.bytes() - remaining, empty, None)

  fun apply(chunks: Array[ByteSeq] val, phase: String)
    : (USize, USize, (String | None))
  =>
    (let size, let empty, let problem) = check(chunks)
    let failure: (String | None) =
      match \exhaustive\ problem
      | None => None
      | _MeasureTooManyBuffers => phase + " / too many buffers"
      | _MeasureRecordTooLarge => phase + " / record too large"
      end
    (size, empty, failure)

class _Expand[A: Any val, B: Any val] is (_Step[A] & _Pending)
  let _computation: StatelessComputation[A, B]
  let _limit: USize
  let _position: USize
  let _label: (String | None)
  let _dest: _Step[B]
  var _values: (Iterator[B] | None) = None
  var _frame: U64 = 0
  var _emitted: USize = 0

  new create(stage: _Split[A, B], dest: _Step[B], cut: (_Cut | None) = None) =>
    _label = _BoundLabel(stage.position(), cut)
    _computation = stage.computation()
    _limit = stage.limit()
    _position = stage.position()
    _dest = dest

  new merged(
    computation: StatelessComputation[A, B],
    limit: USize,
    position: USize,
    dest: _Step[B])
  =>
    _label = "shared / " + _StageLabel(position, computation.name())
    _computation = computation
    _limit = limit
    _position = position
    _dest = dest

  fun key_counts(out: Array[USize] iso): Array[USize] iso^ =>
    _dest.key_counts(consume out)

  fun ref apply(input: A, frame: U64): _Result =>
    // One frame can supply several inputs to the same stage.
    if frame != _frame then
      _frame = frame
      _emitted = 0
    end
    try
      _values = _computation(input)?
      this
    else
      _prefix() + "computation failed"
    end

  fun _prefix(): String =>
    match _label
    | let label: String => label
    else _StageLabel(_position, _computation.name())
    end

  fun ref pull(): (_Result | None) =>
    match _values
    | let values: Iterator[B] =>
      if not values.has_next() then
        _values = None
        return None
      end
      if _emitted >= _limit then
        return _prefix() + "output limit " + _limit.string()
      end
      _emitted = _emitted + 1
      try _dest(values.next()?, _frame)
      else
        _prefix() + "iterator failed"
      end
    else
      _Unreachable()
    end

primitive _BoundLabel
  fun apply(position: USize, cut: (_Cut | None)): (String | None) =>
    match cut
    | let split: _Cut => split.label(position)
    end
