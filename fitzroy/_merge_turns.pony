primitive _LeftInput
  fun label(): String => "left"

primitive _RightInput
  fun label(): String => "right"

type _InputSide is (_LeftInput | _RightInput)

class _MergeLane
  let head: _Head
  let side: _InputSide
  var payload: (_Bytes | None) = None
  var ended: Bool = false

  new create(head': _Head, side': _InputSide) =>
    head = head'
    side = side'

class _MergeHead is _Step[_Bytes]
  var selected: _Head

  new create(head: _Head) => selected = head

  fun key_counts(out: Array[USize] iso): Array[USize] iso^ =>
    selected.key_counts(consume out)

  fun ref apply(input: _Bytes, frame: U64): _Result => selected(input, frame)

primitive _MergeWait
primitive _MergeDrain

type _MergeTurn is (_Action | _MergeLane | _MergeWait | _MergeDrain)

// Keep a frame on the same side until every nested iterator and write
// finishes. Only then may that side read another frame.
class _MergeTurns
  embed _left: _MergeLane
  embed _right: _MergeLane
  embed _head: _MergeHead
  embed _driver: _Driver
  var _first: _MergeLane
  var _active: (_MergeLane | None) = None
  var _draining: Bool = false
  var _reserved: Bool = false

  new create(left: _Head, right: _Head, position: U64 = 0) =>
    _left = _MergeLane(left, _LeftInput)
    _right = _MergeLane(right, _RightInput)
    _first = _left
    _head = _MergeHead(left)
    _driver = _Driver(_head, position)

  fun status(ready: Bool): _StatusPhase =>
    if _draining then _Draining
    elseif ready then _Running
    else _Uninitialized
    end

  fun key_counts(): Array[USize] val =>
    let prefix = _left.head.key_counts(recover iso Array[USize] end)
    _right.head.key_counts(consume prefix)

  fun records(): U64 => _driver.records()

  fun ref _lane(side: _InputSide): _MergeLane =>
    if side is _LeftInput then _left else _right end

  fun ref offer(side: _InputSide, data: _Bytes) =>
    let lane = _lane(side)
    if lane.ended or (lane.payload isnt None) or (_active is lane) then
      _Unreachable()
    end
    lane.payload = data

  fun ref finish(side: _InputSide) => _lane(side).ended = true

  fun ref reserve() => _reserved = true

  fun ref release() =>
    if not _reserved then _Unreachable() end
    _reserved = false

  fun ref written(): Bool => _driver.written()

  fun ref next(): _MergeTurn =>
    if _draining or _driver.blocked() then return _MergeWait end
    match _active
    | let current: _MergeLane =>
      if _driver.idle() then
        _active = None
        return current
      end
      return _result(current, _driver.resume())
    end
    let lane =
      if _reserved then
        if _left.payload is None then return _MergeWait end
        _left
      elseif _first.payload isnt None then _first
      elseif _left.payload isnt None then _left
      elseif _right.payload isnt None then _right
      elseif _left.ended and _right.ended then
        _draining = true
        return _MergeDrain
      else return _MergeWait
      end
    _first = if lane is _left then _right else _left end
    _active = lane
    match lane.payload = None
    | let data: _Bytes =>
      _head.selected = lane.head
      _result(lane, _driver.start(data))
    else _Unreachable()
    end

  fun ref _result(lane: _MergeLane, action: _Action): _MergeTurn =>
    if _driver.idle() then
      _active = None
      return lane
    end
    match action
    | let reason: String => lane.side.label() + " / " + reason
    else action
    end
