use buffered = "buffered"
use c = "collections"

type _Bytes is Array[U8] val
type _Head is _Step[_Bytes]

type _Result is (Array[ByteSeq] val | String | _Pending)

interface ref _Pending
  fun ref pull(): (_Result | None)

// Only a terminal step produces buffers. A String from an intermediate
// computation is ordinary data, even when it looks like a diagnostic.
interface ref _Step[A: Any val]
  fun ref apply(input: A, frame: U64): _Result

class _Read[A: Any val] is _Step[Array[U8] val]
  let _handler: SourceHandler[A]
  let _dest: _Step[A]

  new create(handler: SourceHandler[A], dest: _Step[A]) =>
    _handler = handler
    _dest = dest

  fun ref apply(input: Array[U8] val, frame: U64): _Result =>
    try _dest(_handler.decode(input)?, frame) else "input / decode failed" end

class _Keyed[A: Any val, B: Any val, S: Any ref] is (_Step[A] & _ByKey[A])
  let _stage: _Via[A, B, S]
  let _dest: _Step[B]
  embed _states: c.Map[String, S] = c.Map[String, S]
  let _distributed: Bool
  let _label: (String | None)

  new create(stage: _Via[A, B, S], dest: _Step[B], cut: (_Cut | None)) =>
    _distributed = cut isnt None
    _label = _BoundLabel(stage.position(), cut)
    _stage = stage
    _dest = dest

  fun ref apply(input: A, frame: U64): _Result =>
    selected(input, _stage.key(input), frame)

  fun _name(): String =>
    match _label
    | let label: String => label
    else _stage.label()
    end

  fun ref selected(input: A, key: String, frame: U64): _Result =>
    if _distributed and (key.size() > _Limits.bytes()) then
      return _name() + "key too large"
    end
    let computation = _stage.computation()
    let state =
      try _states(key)?
      else
        if _states.size() >= _stage.limit() then
          return _name() + "key limit " + _stage.limit().string()
        end
        // A short key can keep the entire receive buffer alive.
        let stored: String val = if _distributed then key.clone() else key end
        _states.insert(stored, computation.initial_state())
      end
    try _dest(computation(input, state)?, frame)
    else
      _name() + "computation failed"
    end

class _Write[A: Any val] is _Step[A]
  let _encoder: TCPSinkEncoder[A]

  new create(encoder: TCPSinkEncoder[A]) => _encoder = encoder

  fun ref apply(value: A, frame: U64): (Array[ByteSeq] val | String) =>
    // An encoder can return its own buffers without draining the writer.
    let chunks = _encoder(value, buffered.Writer)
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

primitive _Measure
  fun apply(chunks: Array[ByteSeq] val, phase: String)
    : (USize, USize, (String | None))
  =>
    if chunks.size() > _Limits.buffers() then
      return (0, 0, phase + " / too many buffers")
    end
    var remaining = _Limits.bytes()
    var empty: USize = 0
    for chunk in chunks.values() do
      if chunk.size() > remaining then
        return (0, 0, phase + " / record too large")
      end
      remaining = remaining - chunk.size()
      if chunk.size() == 0 then empty = empty + 1 end
    end
    (_Limits.bytes() - remaining, empty, None)

class _Expand[A: Any val, B: Any val] is (_Step[A] & _Pending)
  let _stage: _Split[A, B]
  let _label: (String | None)
  let _dest: _Step[B]
  var _values: (Iterator[B] | None) = None
  var _frame: U64 = 0
  var _emitted: USize = 0

  new create(stage: _Split[A, B], dest: _Step[B], cut: (_Cut | None) = None) =>
    _label = _BoundLabel(stage.position(), cut)
    _stage = stage
    _dest = dest

  fun ref apply(input: A, frame: U64): _Result =>
    // One frame can supply several inputs to the same stage.
    if frame != _frame then
      _frame = frame
      _emitted = 0
    end
    try
      _values = _stage.computation()(input)?
      this
    else
      _name() + "computation failed"
    end

  fun _name(): String =>
    match _label
    | let label: String => label
    else _stage.label()
    end

  fun ref pull(): (_Result | None) =>
    match _values
    | let values: Iterator[B] =>
      if not values.has_next() then
        _values = None
        return None
      end
      if _emitted >= _stage.limit() then
        return _name() + "output limit " + _stage.limit().string()
      end
      _emitted = _emitted + 1
      try _dest(values.next()?, _frame)
      else
        _name() + "iterator failed"
      end
    else
      _Unreachable()
    end

primitive _BoundLabel
  fun apply(position: USize, cut: (_Cut | None)): (String | None) =>
    match cut
    | let split: _Cut => split.label(position)
    end
