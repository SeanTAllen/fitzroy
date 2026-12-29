use c = "collections"

class _Counting[A: Any val, B: Any val, S: Any ref]
  let _key: String
  let _agg: Aggregation[A, B, S]
  var _acc: S
  var _size: USize = 0
  var queued: Bool = false

  new create(key': String, agg: Aggregation[A, B, S]) =>
    _key = key'
    _agg = agg
    _acc = agg.initial_accumulator()

  new restored(key': String, agg: Aggregation[A, B, S], acc: S, n: USize) =>
    _key = key'
    _agg = agg
    _acc = acc
    _size = n

  fun key(): String => _key
  fun size(): USize => _size
  fun accumulator(): box->S => _acc

  fun ref apply(input: A, count: USize, event: U64): (B | None) =>
    _agg.update(input, _acc)
    _size = _size + 1
    if _size == count then flush(event) end

  fun ref flush(timestamp: U64): (B | None) =>
    if _size == 0 then return None end
    let result = _agg.output(_key, timestamp, _acc)
    _acc = _agg.initial_accumulator()
    _size = 0
    result

class _CountStep[A: Any val, B: Any val, S: Any ref]
  is (_Step[A] & _WindowControl)
  let _key: KeyExtractor[A]
  let _agg: Aggregation[A, B, S]
  let _count: USize
  let _limit: USize
  let _label: String
  let _clock: _FrameTime
  embed _output: _WindowOutput[B]
  embed _states: c.Map[String, _Counting[A, B, S]] =
    c.Map[String, _Counting[A, B, S]]
  embed _touched: Array[_Counting[A, B, S]] = Array[_Counting[A, B, S]]
  var _watermark: U64 = 0

  new create(
    key: KeyExtractor[A],
    agg: Aggregation[A, B, S],
    count: USize,
    limit: USize,
    label: String,
    clock: _FrameTime,
    dest: _Step[B])
  =>
    _key = key
    _agg = agg
    _count = count
    _limit = limit
    _label = label
    _clock = clock
    _output = _WindowOutput[B](dest)

  fun key_counts(out: Array[USize] iso): Array[USize] iso^ =>
    out.push(_states.size())
    _output.key_counts(consume out)

  fun interval(): U64 => 5_000_000_000

  fun ref apply(input: A, frame: U64): _Result =>
    _watermark = _clock.watermark
    let key = _key(input)
    let state =
      try _states(key)?
      else
        if _states.size() >= _limit then
          return _label + "key limit " + _limit.string()
        end
        let stored: String val = key.clone()
        _states.insert(stored, _Counting[A, B, S](stored, _agg))
      end
    // Keep at most one entry per key across any number of full groups.
    if (_count > 1) and (not state.queued) then
      state.queued = true
      _touched.push(state)
    end
    _output.input(frame, state(input, _count, _clock.event))

  fun ref sweep(now: U64, ending: Bool) => None

  fun ref pull(): (_Result | None) =>
    if _touched.size() == 0 then return None end
    try
      let state = _touched.pop()?
      state.queued = false
      _output.swept(state.flush(_watermark))
    else _Unreachable()
    end
