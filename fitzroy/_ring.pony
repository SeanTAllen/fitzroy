class _Vacant

// Every live pane starts on the same grid. A gap can shift that grid
// only after all the old panes have expired.
class _Ring[A: Any val, B: Any val, S: Any ref]
  let _agg: Aggregation[A, B, S]
  let _timing: _WindowTiming
  embed _vacant: _Vacant = _Vacant
  embed _slots: Array[(S | _Vacant)]
  var _occupied: USize = 0

  new create(agg: Aggregation[A, B, S], timing: _WindowTiming) =>
    _agg = agg
    _timing = timing
    _slots = Array[(S | _Vacant)].init(_vacant, timing.slots.usize())

  fun occupied(): Bool => _occupied > 0

  fun _index(start: U64): USize =>
    ((start / _timing.pane) % _timing.slots).usize()

  fun ref update(start: U64, input: A) =>
    let i = _index(start)
    try
      match \exhaustive\ _slots(i)?
      | let empty: _Vacant =>
        let acc = _agg.initial_accumulator()
        _agg.update(input, acc)
        _slots(i)? = acc
        _occupied = _occupied + 1
      | let current: S => _agg.update(input, current)
      end
    else _Unreachable()
    end

  fun ref fold(start: U64, offset: U64, acc: S, budget: USize): (U64, S) =>
    var distance = offset
    var total = acc
    let skip = (distance / _timing.pane).usize()
    var index = (_index(start) + skip) % _slots.size()
    var left = budget
    try
      while (distance < _timing.width) and (left > 0) do
        if _occupied == 0 then return (_timing.width, total) end
        match \exhaustive\ _slots(index)?
        | let empty: _Vacant => None
        | let current: S =>
          total = _agg.combine(total, current)
          if distance < _timing.slide then
            _slots(index)? = _vacant
            _occupied = _occupied - 1
          end
        end
        distance = distance + _timing.pane
        index = index + 1
        if index == _slots.size() then index = 0 end
        left = left - 1
      end
    else _Unreachable()
    end
    (distance, total)

  fun size(): USize => _occupied

  fun saved(start: U64): (this->S | _Vacant box) ? =>
    _slots(_index(start))?

  fun ref restore(start: U64, state: S) ? =>
    let index = _index(start)
    if _slots(index)? isnt _vacant then error end
    _slots(index)? = state
    _occupied = _occupied + 1
