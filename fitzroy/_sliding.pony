class _Sliding[A: Any val, B: Any val, S: Any ref]
  let key: String
  let timing: _WindowTiming
  let agg: Aggregation[A, B, S]
  let identity: S
  let panes: (_Panes[A, B, S] | _Ring[A, B, S])
  var start: U64
  var _highest: U64

  new create(
    key': String,
    windows: RangeWindows[A, B, S],
    timing': _WindowTiming,
    watermark: U64,
    offset: U64)
  =>
    key = key'
    timing = timing'
    agg = windows._aggregation()
    identity = agg.initial_accumulator()
    // Cap each ring at 16 KiB of slots on a 64-bit worker.
    panes =
      if timing.slots <= 2_048 then _Ring[A, B, S](agg, timing)
      else _Panes[A, B, S](agg)
      end
    start = watermark - (timing.delay + offset).min(watermark)
    _highest = watermark

  fun highest(): U64 => _highest

  fun ref receive(
    input: A,
    event: U64,
    watermark: U64,
    policy: LateDataPolicyValue,
    output: _WindowOutput[B],
    frame: U64)
    : _Result
  =>
    _highest = _highest.max(event)
    if (watermark < start) or ((watermark - start) < timing.horizon) then
      return output.input(frame, place(input, event, policy))
    end
    output.input(frame, None)
    // An event in the current set of panes can contribute to a window
    // that closes now. Place all other events after the last closure.
    let deferred =
      if (event >= start) and ((event - start) < timing.horizon) then
        _update(input, event)
        None
      else
        (input, event, policy)
      end
    _Closing[A, B, S](this, output, watermark - timing.horizon, deferred)

  fun ref swept(watermark: U64, flush: Bool, output: _WindowOutput[B])
    : _Result
  =>
    output.swept(None)
    let cutoff =
      if flush then
        // Late placement can populate a pane beyond the highest event.
        if panes.occupied() then _highest.max(start) else _highest end
      elseif watermark < timing.horizon then return output._emit(None)
      else watermark - timing.horizon
      end
    if cutoff < start then return output._emit(None) end
    _Closing[A, B, S](this, output, cutoff)

  fun ref place(input: A, event: U64, policy: LateDataPolicyValue)
    : (B | None)
  =>
    if event >= start then
      _update(input, event)
    else
      match \exhaustive\ policy
      | _DropLate => None
      | _FireLate => _FireLate.output[A, B, S](agg, key, event, input)
      | _PlaceLate => panes.update(start, input)
      end
    end

  fun ref _update(input: A, event: U64) =>
    // A gap can move the grid off a multiple of the pane size.
    panes.update(event - ((event - start) % timing.pane), input)

type _Deferred[A: Any val] is (A, U64, LateDataPolicyValue)

class _Closing[A: Any val, B: Any val, S: Any ref] is _Pending
  let _state: _Sliding[A, B, S]
  let _output: _WindowOutput[B]
  let _gap: U64
  var _remaining: U64
  var _cursor: (_Pane[S] | None)
  var _offset: U64 = 0
  var _acc: S
  var _deferred: (_Deferred[A] | None)

  new create(
    state: _Sliding[A, B, S],
    output: _WindowOutput[B],
    cutoff: U64,
    deferred: (_Deferred[A] | None) = None)
  =>
    _state = state
    _output = output
    (_remaining, _gap) = state.timing.closures(state.start, cutoff)
    _cursor =
      match state.panes
      | let sparse: _Panes[A, B, S] => sparse.first
      end
    _acc = state.identity
    _deferred = deferred

  fun ref pull(): (_Result | None) =>
    if _remaining == 0 then
      match _deferred = None
      | (let input: A, let event: U64, let policy: LateDataPolicyValue) =>
        return _output._emit(_state.place(input, event, policy))
      end
      return None
    end

    let timing = _state.timing
    let start = _state.start
    // Limit each turn even when one window spans many panes.
    let budget: USize = 64
    match \exhaustive\ _state.panes
    | let ring: _Ring[A, B, S] =>
      (_offset, _acc) = ring.fold(start, _offset, _acc, budget)
      if _offset < timing.width then return _output._emit(None) end
      _offset = 0
    | let sparse: _Panes[A, B, S] =>
      var left = budget
      while left > 0 do
        match _cursor
        | let leaf: _Pane[S] if (leaf.start - start) < timing.width =>
          _cursor = leaf.next
          _acc = _state.agg.combine(_acc, leaf.acc)
          if (leaf.start - start) < timing.slide then sparse.expire() end
          left = left - 1
        else break
        end
      end
      if left == 0 then return _output._emit(None) end
      _cursor = sparse.first
    end
    _remaining = _remaining - 1
    let jump = if _remaining == 0 then _gap else U64(0) end
    let last = _advance(start, timing.width - 1)
    _state.start = _advance(_advance(start, timing.slide), jump)
    let total = _acc = _state.identity
    _output._emit(_state.agg.output(_state.key, last, total))

  fun _advance(start: U64, distance: U64): U64 =>
    start + distance.min(U64.max_value() - start)
