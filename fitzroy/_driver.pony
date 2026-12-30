type _Action is (_SinkBuffers | _Batch | String | None)

primitive _DriverBusy
primitive _DriverStopped
primitive _DriverPaused

type _DriverPauseError is (_DriverBusy | _DriverStopped | _DriverPaused)

class val _DriverPause
  let position: U64

  new val _create(position': U64) => position = position'

// A numeric epoch alone would let the raw writer omit the output receipt.
class val _CommittedCoordEpoch
  let value: U64

  new val create(value': U64) => value = value'

class _CheckpointBinding
  let description: String
  let limits: Array[USize] val
  let slots: Array[_StateSlot]
  let epoch: (U64 | _CommittedCoordEpoch | None)

  new create(spec': _CheckpointSpec, slots': Array[_StateSlot]) =>
    description = spec'.description
    limits = spec'.limits
    slots = slots'
    epoch = None
    _verify(limits, slots)

  new coordinated(
    spec': _CoordinatedSpec,
    slots': Array[_StateSlot],
    active_epoch: U64)
  =>
    description = spec'.description
    limits = spec'.limits
    slots = slots'
    epoch = active_epoch
    _verify(limits, slots)

  new committed(
    spec': _CommittedCoordSpec,
    slots': Array[_StateSlot],
    active_epoch: U64)
  =>
    description = spec'.description
    limits = spec'.limits
    slots = slots'
    epoch = _CommittedCoordEpoch(active_epoch)
    _verify(limits, slots)

  fun _verify(expected: Array[USize] val, actual: Array[_StateSlot] box) =>
    if actual.size() != expected.size() then _Unreachable() end
    var i: USize = 0
    while i < actual.size() do
      try
        if actual(i)?.limit() != expected(i)? then _Unreachable() end
      else
        _Unreachable()
      end
      i = i + 1
    end

// Finish the innermost iterator before asking its parent for another
// value. A sweep stays on the stack while its current key emits results.
class _Driver
  let _head: _Step[Array[U8] val]
  let _inbound: (_Inbound | None)
  embed _stack: Array[_Pending] = Array[_Pending]
  let _checkpoint: (_CheckpointBinding | None)
  let _keep_empty: Bool
  var _records: U64
  var _completed: U64
  var _completed_frame: U64
  var _waiting: Bool = false
  var _stopped: Bool = false
  var _sealed: Bool = false
  var _pause: (_DriverPause | None) = None

  new create(
    head: _Step[Array[U8] val],
    position: U64 = 0,
    checkpoint: (_CheckpointBinding | None) = None,
    keep_empty: Bool = false)
  =>
    _head = head
    _inbound = None
    _keep_empty = keep_empty
    _records = position
    _completed = position
    _completed_frame = position
    _checkpoint = checkpoint

  new inbound(
    head: _Inbound,
    checkpoint: (_CheckpointBinding | None) = None,
    keep_empty: Bool = false)
  =>
    _head = head
    _inbound = head
    _keep_empty = keep_empty
    _records = 0
    _completed = 0
    _completed_frame = head.original_frame()
    _checkpoint = checkpoint

  fun key_counts(): Array[USize] val =>
    _head.key_counts(recover iso Array[USize] end)

  fun records(): U64 => _records
  fun completed(): U64 => _completed

  fun original_frame(): U64 =>
    if _inbound isnt None then _completed_frame else _completed end

  // A write can belong to a new frame while the last completed transfer
  // still belongs to an earlier one.
  fun output_frame(): U64 =>
    if (not _waiting) or _stopped then _Unreachable() end
    match _inbound
    | let recv: _Inbound box => recv.original_frame()
    else _records
    end

  fun ref advance_floor(pos: U64) =>
    match _inbound
    | let recv: _Inbound => recv.advance_floor(pos)
    end

  fun stopped(): Bool => _stopped
  fun pending(): Bool => _stack.size() > 0
  fun blocked(): Bool => _waiting or _stopped or (_pause isnt None)
  fun idle(): Bool => (not blocked()) and (not pending())
  fun paused(): Bool => (not _stopped) and (_pause isnt None)

  fun is_paused(token: _DriverPause): Bool =>
    (not _stopped) and (_pause is token)

  fun ref _mark_completed() =>
    _completed = _records
    match _inbound
    | let recv: _Inbound box => _completed_frame = recv.original_frame()
    end

  fun ref windows(): (_WindowControl | None) =>
    match _head
    | let head: _WindowHead => head.control
    end

  fun finalized(): Bool =>
    match _head
    | let head: _WindowHead box =>
      match head.control
      | let w: _FinalWindow box => w.finalized()
      else false
      end
    else false
    end

  fun ref flush_windows(): Bool =>
    if _completed == 0 then return false end
    match windows()
    | let w: _FinalWindow if not w.finalized() =>
      sweep(w, 0, true)
      true
    else false
    end

  fun ref sweep(control: _WindowControl, now: U64, ending: Bool) =>
    if not idle() then _Unreachable() end
    control.sweep(now, ending)
    _stack.push(control)

  fun ref start(payload: Array[U8] val): _Action =>
    if blocked() or pending() then _Unreachable() end
    _sealed = true
    try _records = _records +? 1
    else
      _stopped = true
      return "input / record count overflow"
    end
    let action = _accept(_head(payload, _records))
    if (not _stopped) and (not _waiting) and (not pending()) then
      _mark_completed()
    end
    action

  fun ref resume(): _Action =>
    if blocked() then return None end
    try
      match \exhaustive\ _stack(_stack.size() - 1)?.pull()
      | None =>
        _stack.pop()?
        if not pending() then _mark_completed() end
        None
      | let result: _Result => _accept(result)
      end
    else
      _Unreachable()
    end

  fun ref _accept(result: _Result): _Action =>
    match \exhaustive\ result
    | _SkipWindow => None
    | let child: _Pending =>
      _stack.push(child)
      None
    | let output: Array[ByteSeq] val =>
      // A committed record has an identity even if its payload is empty.
      // A filter with no result never reaches this branch.
      if _keep_empty or (output.size() > 0) then
        _waiting = true
        output
      end
    | let batch: _Batch =>
      _waiting = true
      batch
    | let reason: String =>
      _stopped = true
      reason
    end

  fun ref written(): Bool =>
    if (not _waiting) or _stopped then return false end
    _waiting = false
    if not pending() then _mark_completed() end
    true

  fun ref pause(): (_DriverPause | _DriverPauseError) =>
    if _stopped then return _DriverStopped end
    if _pause isnt None then return _DriverPaused end
    if _waiting or pending() then return _DriverBusy end
    _sealed = true
    let token = _DriverPause._create(_completed)
    _pause = token
    token

  fun ref unpause(token: _DriverPause): Bool =>
    if _stopped or (_pause isnt token) then return false end
    _pause = None
    true

  fun ref close(): (String | None) =>
    _stopped = true
    _sealed = true
    if _waiting then "output / incomplete write"
    elseif pending() then "input / incomplete computation"
    elseif _pause isnt None then "checkpoint / incomplete"
    end

  fun _checkpoint_binding(): (_CheckpointBinding box | None) => _checkpoint

  fun _valid_windows(): Bool =>
    match _head
    | let head: _WindowHead box =>
      match head.control
      | let w: _FinalWindow box => (_completed == 0) or w.restored()
      else false
      end
    else true
    end

  fun ref _seal_restore() => _sealed = true

  fun ref _load_slot(index: USize, key: String, data: _Bytes)
    : (String | None)
  =>
    if _sealed or blocked() or pending() then
      return "checkpoint / read / driver sealed"
    end
    match _checkpoint
    | let binding: _CheckpointBinding =>
      try
        let slot = binding.slots(index)?
        match \exhaustive\ slot.load(key, data)
        | None => None
        | let problem: _SlotLoadError => _CheckpointError.load(slot, problem)
        end
      else
        _Unreachable()
        "checkpoint / read / invalid stage index"
      end
    else
      _Unreachable()
      "checkpoint / read / missing checkpoint binding"
    end

  fun _slot_size(index: USize): USize ? =>
    match _checkpoint
    | let binding: _CheckpointBinding box => binding.slots(index)?.size()
    else error
    end
