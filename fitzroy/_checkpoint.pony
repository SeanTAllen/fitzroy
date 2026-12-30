use buffered = "buffered"
use m = "msgpack"

class val _StatelessStage
  let position: USize
  let name: String
  let limit: USize

  new val create(position': USize, name': String, limit': USize) =>
    position = position'
    name = name'
    limit = limit'

class val _KeyedStage
  let position: USize
  let name: String
  let limit: USize
  let schema: String
  let collect: Bool

  new val create(
    position': USize,
    name': String,
    limit': USize,
    schema': String,
    collect': Bool = false)
  =>
    collect = collect'
    position = position'
    name = name'
    limit = limit'
    schema = schema'

type _CheckpointStage is
  (_StatelessStage | _KeyedStage | _PaneStage | _GroupStage | _EphemeralStage)

primitive _PlainU32

class val _PlainFramed
  let size: USize

  new val create(size': USize) => size = size'

class val _ReplaySourceDesc
  let stream_id: String
  let timed: Bool

  new val create(stream_id': String, timed': Bool = false) =>
    stream_id = stream_id'
    timed = timed'

type _SourceDesc is (_PlainU32 | _PlainFramed | _ReplaySourceDesc)

// Omit endpoints, worker placement, and transfer codecs so checkpoints
// stay portable across restarts.
primitive _CheckpointDescribe
  fun apply(
    name: String,
    revision: String,
    source: String,
    desc: _SourceDesc,
    stages: Array[_CheckpointStage] box)
    : String ?
  =>
    let out: buffered.Writer = buffered.Writer
    m.MessagePackEncoder.array(out, 6)
    m.MessagePackEncoder.uint(out, 1) // Checkpoint description version.
    _Describe._bin(out, name)?
    _Describe._bin(out, revision)?
    _Describe._bin(out, source)?
    match \exhaustive\ desc
    | _PlainU32 =>
      m.MessagePackEncoder.array(out, 2)
      m.MessagePackEncoder.uint(out, 0)
      m.MessagePackEncoder.uint(out, 4)
    | let framed: _PlainFramed =>
      m.MessagePackEncoder.array(out, 2)
      m.MessagePackEncoder.uint(out, 1)
      m.MessagePackEncoder.uint(out, framed.size.u64())
    | let replay: _ReplaySourceDesc =>
      if replay.stream_id.size() == 0 then error end
      m.MessagePackEncoder.array(out, 3)
      m.MessagePackEncoder.uint(out, 2)
      m.MessagePackEncoder.uint(out, _ReplayWire.version())
      _Describe._bin(out, replay.stream_id)?
    end
    _encode_stages(out, stages)?
    if out.size() > _Limits.description() then error end
    _Describe._finish(out)

  fun _encode_stages(
    out: buffered.Writer,
    stages: Array[_CheckpointStage] box)
    ?
  =>
    if stages.size() > _Limits.description() then error end
    m.MessagePackEncoder.array(out, stages.size().u32())
    for stage in stages.values() do
      if out.size() > _Limits.description() then error end
      match \exhaustive\ stage
      | let s: _StatelessStage =>
        m.MessagePackEncoder.array(out, 4)
        m.MessagePackEncoder.uint(out, 1)
        m.MessagePackEncoder.uint(out, s.position.u64())
        _Describe._bin(out, s.name)?
        m.MessagePackEncoder.uint(out, s.limit.u64())
      | let w: _PaneStage => w.describe(out)?
      | let g: _GroupStage => g.describe(out)?
      | let e: _EphemeralStage => e.describe(out)?
      | let k: _KeyedStage =>
        m.MessagePackEncoder.array(out, 5)
        m.MessagePackEncoder.uint(out, if k.collect then 4 else 2 end)
        m.MessagePackEncoder.uint(out, k.position.u64())
        _Describe._bin(out, k.name)?
        m.MessagePackEncoder.uint(out, k.limit.u64())
        _Describe._bin(out, k.schema)?
      end
    end

class val _CheckpointSpec
  let description: String
  let limits: Array[USize] val
  let stream_id: String
  let windowed: Bool
  let _launch: _CheckpointBinder

  new val create(
    name: String,
    revision: String,
    source: String,
    desc: _SourceDesc,
    stages: Array[_CheckpointStage] val,
    launch: _CheckpointBinder)
    ?
  =>
    description = _CheckpointDescribe(name, revision, source, desc, stages)?
    var has_window = false
    let built = recover trn Array[USize] end
    for stage in stages.values() do
      match \exhaustive\ stage
      | let keyed: _KeyedStage => built.push(keyed.limit)
      | let w: _PaneStage =>
        has_window = true
        built.push(w.limit())
      | let g: _GroupStage =>
        has_window = true
        built.push(g.limit())
      | let e: _EphemeralStage =>
        has_window = true
        built.push(e.limit())
      | let _: _StatelessStage => None
      end
    end
    windowed = has_window
    limits = consume built
    stream_id =
      match \exhaustive\ desc
      | let replay: _ReplaySourceDesc => replay.stream_id
      | _PlainU32 | let _: _PlainFramed => ""
      end
    _launch = launch

  fun val bind(): _Driver iso^ =>
    let driver = _bind_at(0)
    driver._seal_restore()
    consume driver

  fun val _bind_at(position: U64, keep_empty: Bool = false): _Driver iso^ =>
    let spec: _CheckpointSpec = this
    let launch = _launch
    let expected = limits.size()
    recover iso
      let slots = Array[_StateSlot](expected)
      let head = launch.bind_checkpoint(slots)
      _Driver(head, position, _CheckpointBinding(spec, slots), keep_empty)
    end

primitive _StepProgress
primitive _StepDone

primitive _StepBudget
  fun exhausted(
    progressed: Bool,
    entries: USize,
    bytes: USize,
    max_entries: USize,
    max_bytes: USize)
    : Bool
  =>
    progressed and ((entries >= max_entries) or (bytes >= max_bytes))

  fun add(done: USize, amount: USize, limit: USize): USize =>
    if (done >= limit) or (amount >= (limit - done)) then
      limit
    else
      done + amount
    end

class _SnapshotStage
  let slot: _StateSlot box
  let entries: _SlotEntries
  let count: USize

  new create(slot': _StateSlot box, entries': _SlotEntries, count': USize) =>
    slot = slot'
    entries = entries'
    count = count'

class _PreparedReady
  let driver: _Driver
  let pause: _DriverPause
  let description: String
  let limits: Array[USize] val
  let epoch: (U64 | None)
  let position: U64
  let owns_pause: Bool
  let stages: Array[_SnapshotStage]
  let max_entries: USize
  let max_bytes: USize

  new create(
    driver': _Driver,
    pause': _DriverPause,
    description': String,
    limits': Array[USize] val,
    epoch': (U64 | None),
    position': U64,
    owns_pause': Bool,
    stages': Array[_SnapshotStage],
    max_entries': USize,
    max_bytes': USize)
  =>
    driver = driver'
    pause = pause'
    description = description'
    limits = limits'
    epoch = epoch'
    position = position'
    owns_pause = owns_pause'
    stages = stages'
    max_entries = max_entries'
    max_bytes = max_bytes'

primitive _PreparedStarted
primitive _PreparedCancelled

type _PreparedState is (_PreparedReady | _PreparedStarted | _PreparedCancelled)

class _PreparedSnapshot
  var _state: _PreparedState

  new _create(ready: _PreparedReady) =>
    _state = ready

  fun ref cancel() =>
    match \exhaustive\ _state
    | let ready: _PreparedReady =>
      _state = _PreparedCancelled
      if ready.owns_pause then ready.driver.unpause(ready.pause) end
    | _PreparedStarted | _PreparedCancelled => None
    end

  fun ref _claim_ready(): (_PreparedReady | String) =>
    let ready =
      match \exhaustive\ _state
      | let active: _PreparedReady => active
      | _PreparedStarted =>
        return "checkpoint / write / snapshot already started"
      | _PreparedCancelled =>
        return "checkpoint / write / snapshot cancelled"
      end
    _state = _PreparedStarted
    if not ready.driver.is_paused(ready.pause) then
      return "checkpoint / write / driver not paused"
    end
    ready

  fun ref _finish_start(
    ready: _PreparedReady,
    opened: (_ImageWriter | _ImageError),
    policy: _SnapshotPause)
    : (_Snapshot | String)
  =>
    match \exhaustive\ opened
    | let writer: _ImageWriter =>
      _Snapshot._create(
        ready.position,
        _SnapshotWorking(ready.driver, ready.pause, ready.stages, writer),
        ready.max_entries,
        ready.max_bytes,
        policy)
    | let problem: _ImageError =>
      if ready.owns_pause then ready.driver.unpause(ready.pause) end
      _CheckpointError.image("checkpoint / write", problem)
    end

  fun ref _start(
    output: _ImageOutput,
    auto_unpause: Bool = true)
    : (_Snapshot | String)
  =>
    let ready =
      match \exhaustive\ _claim_ready()
      | let active: _PreparedReady => active
      | let err: String => return err
      end
    if ready.epoch isnt None then
      if ready.owns_pause then ready.driver.unpause(ready.pause) end
      return "checkpoint / write / incompatible checkpoint epoch"
    end
    let opened =
      _Image.writer(output, ready.description, ready.limits, ready.position)
    _finish_start(ready, opened, _PausePolicy(auto_unpause))

  fun ref _start_v2(
    output: _ImageOutput,
    cp_id: U64,
    commit_epoch: U64,
    peer_digest: _Bytes,
    role: _CoordRole,
    auto_unpause: Bool = false)
    : (_Snapshot | String)
  =>
    let ready =
      match \exhaustive\ _claim_ready()
      | let active: _PreparedReady => active
      | let err: String => return err
      end
    match ready.epoch
    | let ep: U64 if ep == commit_epoch => None
    else
      if ready.owns_pause then ready.driver.unpause(ready.pause) end
      return "checkpoint / write / incompatible checkpoint epoch"
    end
    let meta = _ImageMeta(cp_id, ready.position, commit_epoch, peer_digest)
    let opened =
      _Image.writer_v2(output, ready.description, ready.limits, meta, role)
    _finish_start(ready, opened, _PausePolicy(auto_unpause))

class _SnapshotWorking
  let driver: _Driver
  let pause: _DriverPause
  let stages: Array[_SnapshotStage]
  let writer: _ImageWriter
  var stage: USize = 0
  var opened: Bool = false
  var remaining: USize = 0

  new create(
    driver': _Driver,
    pause': _DriverPause,
    stages': Array[_SnapshotStage],
    writer': _ImageWriter)
  =>
    driver = driver'
    pause = pause'
    stages = stages'
    writer = writer'

class _SnapshotFinishedPaused
  let driver: _Driver
  let pause: _DriverPause

  new create(driver': _Driver, pause': _DriverPause) =>
    driver = driver'
    pause = pause'

primitive _SnapshotDone
primitive _SnapshotAborted

class val _SnapshotFailed
  let reason: String

  new val create(reason': String) => reason = reason'

type _SnapshotState is
  ( _SnapshotWorking
  | _SnapshotFinishedPaused
  | _SnapshotDone
  | _SnapshotAborted
  | _SnapshotFailed )

class _RestoreLoading
  var _driver: (_Driver iso | None)
  let reader: _ImageReader
  let stage_count: USize
  let expected_digest: (_Bytes | None)
  var stage: USize = 0
  var remaining: U64 = 0

  new create(
    driver': _Driver iso,
    reader': _ImageReader,
    count: USize,
    expected_digest': (_Bytes | None) = None)
  =>
    _driver = consume driver'
    reader = reader'
    stage_count = count
    expected_digest = expected_digest'

  fun ref load(index: USize, key: String, data: _Bytes): (String | None) =>
    match (_driver = None)
    | let d: _Driver iso =>
      let err = d._load_slot(index, key, data)
      _driver = consume d
      err
    else
      _Unreachable()
      "checkpoint / read / missing driver"
    end

  fun ref valid_windows(): Bool =>
    match (_driver = None)
    | let driver: _Driver iso =>
      let valid = driver._valid_windows()
      _driver = consume driver
      valid
    else false
    end

  fun ref take_driver(): _Driver iso^ ? =>
    match (_driver = None)
    | let d: _Driver iso =>
      d._seal_restore()
      consume d
    else error
    end

primitive _RestoreDone
primitive _RestoreAborted

class val _RestoreFailed
  let reason: String

  new val create(reason': String) => reason = reason'

type _RestoreState is
  (_RestoreLoading | _RestoreDone | _RestoreAborted | _RestoreFailed)

primitive _CheckpointError
  fun stage(phase: String, slot: _StateSlot box, detail: String): String =>
    phase + " / " + _StageLabel(slot.position(), slot.name()) + detail

  fun image(phase: String, problem: _ImageError): String =>
    match \exhaustive\ problem
    | _ImageIOError => phase + " / IO failed"
    | _ImageDigestError => phase + " / digest failed"
    | _ImageInvalid => phase + " / invalid checkpoint image"
    | _ImageMismatch => phase + " / incompatible checkpoint description"
    | _ImageOrderError => phase + " / invalid checkpoint sequence"
    end

  fun entry(slot: _StateSlot box, problem: _SlotEntryError): String =>
    let detail =
      match \exhaustive\ problem
      | _SlotKeyTooLarge => "key too large"
      | _SlotEncodeFailed => "state encode failed"
      | _SlotTooManyBuffers => "too many state buffers"
      | _SlotValueTooLarge => "state value too large"
      | _SlotOrderError => "state modified during snapshot"
      end
    stage("checkpoint / write", slot, detail)

  fun load(slot: _StateSlot box, problem: _SlotLoadError): String =>
    let detail =
      match \exhaustive\ problem
      | _SlotMissingCodec => "missing state codec"
      | _SlotOrderError => "state loaded after processing"
      | _SlotKeyTooLarge => "key too large"
      | _SlotValueTooLarge => "state value too large"
      | _SlotDuplicateKey => "duplicate key"
      | _SlotKeyLimit =>
        let limit =
          match slot
          | let w: _FinalWindow box => w.key_limit()
          else slot.limit()
          end
        "key limit " + limit.string()
      | _SlotDecodeFailed => "state decode failed"
      end
    stage("checkpoint / read", slot, detail)

primitive _Checkpoint
  fun snapshot(
    driver: _Driver,
    output: _ImageOutput,
    max_entries: USize = 64,
    max_bytes: USize = 262_144)
    : (_Snapshot | _DriverBusy | String)
  =>
    match \exhaustive\ _prepare_snapshot(driver, max_entries, max_bytes)
    | let prepared: _PreparedSnapshot =>
      prepared._start(output)
    | _DriverBusy => _DriverBusy
    | let err: String => err
    end

  fun _prepare_snapshot(
    driver: _Driver,
    max_entries: USize,
    max_bytes: USize,
    held_pause: (_DriverPause | None) = None,
    position_override: (U64 | None) = None)
    : (_PreparedSnapshot | _DriverBusy | String)
  =>
    if (max_entries == 0) or (max_bytes == 0) then
      return "checkpoint / write / invalid budget"
    end
    let binding =
      match driver._checkpoint_binding()
      | let found: _CheckpointBinding box => found
      else return "checkpoint / write / missing checkpoint binding"
      end
    let description = binding.description
    let limits = binding.limits
    let epoch: (U64 | None) =
      match \exhaustive\ binding.epoch
      | let raw: U64 => raw
      | None => None
      | let _: _CommittedCoordEpoch =>
        return "checkpoint / write / committed output requires a receipt"
      end
    (let pause, let owns_pause) =
      match \exhaustive\ held_pause
      | let token: _DriverPause =>
        if not driver.is_paused(token) then
          return "checkpoint / write / driver not paused"
        end
        (token, false)
      | None =>
        match \exhaustive\ driver.pause()
        | let token: _DriverPause => (token, true)
        | _DriverBusy => return _DriverBusy
        | _DriverStopped => return "checkpoint / write / driver stopped"
        | _DriverPaused => return "checkpoint / write / driver already paused"
        end
      end
    let snap_pos =
      match \exhaustive\ position_override
      | let pos: U64 => pos
      | None => pause.position
      end
    let stages =
      match \exhaustive\ _stages(binding, snap_pos)
      | let result: Array[_SnapshotStage] => result
      | let reason: String =>
        if owns_pause then driver.unpause(pause) end
        return reason
      end
    _PreparedSnapshot._create(
      _PreparedReady(
        driver,
        pause,
        description,
        limits,
        epoch,
        snap_pos,
        owns_pause,
        stages,
        max_entries,
        max_bytes))

  fun _stages(binding: _CheckpointBinding box, snap_pos: U64)
    : (Array[_SnapshotStage] | String)
  =>
    let slots = binding.slots
    let limits = binding.limits
    let stages = Array[_SnapshotStage](slots.size())
    var i: USize = 0
    while i < slots.size() do
      try
        let slot: _StateSlot box = slots(i)?
        // Open each stage iterator now so step fails if state changes before
        // finish.
        let entries =
          match \exhaustive\ slot.entries()
          | let it: _SlotEntries => it
          | _SlotMissingCodec =>
            return _CheckpointError.stage(
              "checkpoint / write", slot, "missing state codec")
          end
        let count = slot.size()
        if (snap_pos == 0) and (count > 0) then
          return _CheckpointError.stage(
            "checkpoint / write", slot, "nonempty state at position 0")
        end
        if count > limits(i)? then
          return _CheckpointError.stage(
            "checkpoint / write", slot, "key limit " + slot.limit().string())
        end
        stages.push(_SnapshotStage(slot, entries, count))
      else
        _Unreachable()
      end
      i = i + 1
    end
    stages

  fun restore(
    spec: _CheckpointSpec,
    input: _ImageInput,
    max_entries: USize = 64,
    max_bytes: USize = 262_144)
    : (_Restore | String)
  =>
    if (max_entries == 0) or (max_bytes == 0) then
      return "checkpoint / read / invalid budget"
    end
    let reader =
      match \exhaustive\ _Image.reader(input, spec.description, spec.limits)
      | let stream: _ImageReader => stream
      | let problem: _ImageError =>
        return _CheckpointError.image("checkpoint / read", problem)
      end
    let driver = spec._bind_at(reader.position())
    _Restore._create(
      _RestoreLoading(consume driver, reader, spec.limits.size()),
      max_entries,
      max_bytes)

  fun restore_v2(
    spec: _CoordinatedSpec,
    input: _ImageInput,
    active_epoch: U64,
    expected_meta: _ImageMeta,
    expected_digest: (_Bytes | None),
    max_entries: USize = 64,
    max_bytes: USize = 262_144)
    : (_Restore | String)
  =>
    if (max_entries == 0) or (max_bytes == 0) then
      return "checkpoint / read / invalid budget"
    end
    if (active_epoch == 0) or (active_epoch <= expected_meta.commit_epoch) then
      return "checkpoint / read / invalid epoch"
    end
    if not expected_meta.valid_for(spec.role) then
      return "checkpoint / read / invalid checkpoint image"
    end
    match \exhaustive\ spec.role
    | _CoordConnectorRole =>
      if expected_digest isnt None then
        return "checkpoint / read / invalid digest"
      end
    | _CoordListenerRole =>
      match expected_digest
      | let d: _Bytes if d.size() == 32 => None
      else return "checkpoint / read / invalid digest"
      end
    end
    let reader =
      match \exhaustive\
        _Image.reader_v2(input, spec.description, spec.limits, spec.role)
      | let stream: _ImageReader => stream
      | let problem: _ImageError =>
        return _CheckpointError.image("checkpoint / read", problem)
      end
    match reader.meta()
    | let found: _ImageMeta =>
      if not found.matches(expected_meta) then
        return "checkpoint / read / checkpoint metadata mismatch"
      end
    else
      _Unreachable()
      return "checkpoint / read / invalid checkpoint image"
    end
    let driver =
      try spec._bind_restore(active_epoch, expected_meta.position)?
      else return "checkpoint / read / cannot bind pipeline"
      end
    _Restore._create(
      _RestoreLoading(
        consume driver, reader, spec.limits.size(), expected_digest),
      max_entries,
      max_bytes)

// Storage can hold the pause after a successful write. A caller
// that owns the pause keeps it even on failure or cancellation.
primitive _ReleasePause
primitive _HoldOnSuccess
primitive _CallerPause

type _SnapshotPause is (_ReleasePause | _HoldOnSuccess | _CallerPause)

primitive _PausePolicy
  fun apply(auto_unpause: Bool): _SnapshotPause =>
    if auto_unpause then _ReleasePause else _HoldOnSuccess end

class _Snapshot
  let _position: U64
  let _max_entries: USize
  let _max_bytes: USize
  let _policy: _SnapshotPause
  var _digest: (_Bytes | None) = None
  var _state: _SnapshotState

  new _create(
    position': U64,
    working: _SnapshotWorking,
    max_entries: USize,
    max_bytes: USize,
    policy: _SnapshotPause)
  =>
    _position = position'
    _state = working
    _max_entries = max_entries
    _max_bytes = max_bytes
    _policy = policy

  fun position(): U64 => _position
  fun digest(): (_Bytes | None) => _digest

  fun ref step(): (_StepProgress | _StepDone | String) =>
    let work =
      match \exhaustive\ _state
      | let active: _SnapshotWorking => active
      | let _: _SnapshotFinishedPaused =>
        return "checkpoint / write / snapshot already finished"
      | _SnapshotDone =>
        return "checkpoint / write / snapshot already finished"
      | _SnapshotAborted => return "checkpoint / write / snapshot aborted"
      | let failed: _SnapshotFailed => return failed.reason
      end
    if not work.driver.is_paused(work.pause) then
      return _fail(work, "checkpoint / write / driver not paused")
    end
    var progressed: Bool = false
    var entries_done: USize = 0
    var bytes_done: USize = 0
    while work.stage < work.stages.size() do
      if _StepBudget.exhausted(
        progressed, entries_done, bytes_done, _max_entries, _max_bytes)
      then
        return _StepProgress
      end
      let current =
        try work.stages(work.stage)?
        else
          _Unreachable()
          return _fail(work, "checkpoint / write / invalid stage index")
        end
      if not work.opened then
        var total = current.count
        match current.entries
        | let panes: _CountEntries =>
          match panes.count_step(work.pause.position)
          | let count: USize => total = count
          | _SlotOrderError =>
            return _fail(
              work, _CheckpointError.entry(current.slot, _SlotOrderError))
          else
            progressed = true
            entries_done = entries_done + 1
            continue
          end
        end
        match work.writer.section(total.u64())
        | let problem: _ImageError =>
          return _fail(
            work, _CheckpointError.image("checkpoint / write", problem))
        end
        work.opened = true
        work.remaining = total
        progressed = true
        bytes_done =
          _StepBudget.add(bytes_done, _Image.section_header_size(), _max_bytes)
      end
      while work.remaining > 0 do
        if _StepBudget.exhausted(
          progressed, entries_done, bytes_done, _max_entries, _max_bytes)
        then
          return _StepProgress
        end
        (let key, let chunks, let status) = current.entries.next()
        match \exhaustive\ status
        | None =>
          (let framed_bytes, let err) = work.writer.entry(key, chunks)
          match err
          | let problem: _ImageError =>
            return _fail(
              work, _CheckpointError.image("checkpoint / write", problem))
          end
          work.remaining = work.remaining - 1
          progressed = true
          entries_done = entries_done + 1
          bytes_done = _StepBudget.add(bytes_done, framed_bytes, _max_bytes)
        | _SlotSkip =>
          progressed = true
          entries_done = entries_done + 1
        | _SlotEnd =>
          return _fail(
            work, _CheckpointError.entry(current.slot, _SlotOrderError))
        | let problem: _SlotEntryError =>
          return _fail(work, _CheckpointError.entry(current.slot, problem))
        end
      end
      (_, _, let end_status) = current.entries.next()
      match \exhaustive\ end_status
      | _SlotEnd => None
      | None | _SlotSkip =>
        return _fail(
          work, _CheckpointError.entry(current.slot, _SlotOrderError))
      | let problem: _SlotEntryError =>
        return _fail(work, _CheckpointError.entry(current.slot, problem))
      end
      work.opened = false
      work.stage = work.stage + 1
    end
    // Re-verify all stages before writing the final digest.
    var check: USize = 0
    while check < work.stages.size() do
      try
        let stage = work.stages(check)?
        (_, _, let status) = stage.entries.next()
        match \exhaustive\ status
        | _SlotEnd => None
        | None | _SlotSkip =>
          return _fail(
            work, _CheckpointError.entry(stage.slot, _SlotOrderError))
        | let problem: _SlotEntryError =>
          return _fail(work, _CheckpointError.entry(stage.slot, problem))
        end
      else
        _Unreachable()
      end
      check = check + 1
    end
    if not work.driver.is_paused(work.pause) then
      return _fail(work, "checkpoint / write / driver not paused")
    end
    match work.writer.finish()
    | let problem: _ImageError =>
      return _fail(work, _CheckpointError.image("checkpoint / write", problem))
    end
    if _policy is _ReleasePause then
      if not work.driver.unpause(work.pause) then
        return _fail(work, "checkpoint / write / driver not paused")
      end
    elseif not work.driver.is_paused(work.pause) then
      return _fail(work, "checkpoint / write / driver not paused")
    end
    _digest = work.writer.digest()
    _state =
      if _policy is _HoldOnSuccess then
        _SnapshotFinishedPaused(work.driver, work.pause)
      else _SnapshotDone
      end
    _StepDone

  fun _check_finished_paused(): (String | None) =>
    match \exhaustive\ _state
    | let paused: _SnapshotFinishedPaused box =>
      if paused.driver.is_paused(paused.pause) then None
      else "checkpoint / write / driver not paused"
      end
    | let _: _SnapshotWorking box
    | _SnapshotDone
    | _SnapshotAborted
    | let _: _SnapshotFailed => "checkpoint / write / driver not paused"
    end

  fun ref _release_pause(): (String | None) =>
    match \exhaustive\ _state
    | let paused: _SnapshotFinishedPaused =>
      if paused.driver.unpause(paused.pause) then
        _state = _SnapshotDone
        None
      else
        let err = "checkpoint / write / driver not paused"
        _digest = None
        _state = _SnapshotFailed(err)
        err
      end
    | let _: _SnapshotWorking
    | _SnapshotDone
    | _SnapshotAborted
    | let _: _SnapshotFailed => "checkpoint / write / driver not paused"
    end

  fun ref _take_pause(): (_DriverPause | None) =>
    match \exhaustive\ _state
    | let paused: _SnapshotFinishedPaused =>
      if paused.driver.is_paused(paused.pause) then
        _state = _SnapshotDone
        paused.pause
      else
        _digest = None
        _state = _SnapshotFailed("checkpoint / write / driver not paused")
        None
      end
    | let _: _SnapshotWorking
    | _SnapshotDone
    | _SnapshotAborted
    | let _: _SnapshotFailed => None
    end

  fun ref abort() =>
    match \exhaustive\ _state
    | let work: _SnapshotWorking =>
      _digest = None
      _state = _SnapshotAborted
      if _policy isnt _CallerPause then work.driver.unpause(work.pause) end
    | let paused: _SnapshotFinishedPaused =>
      _digest = None
      _state = _SnapshotAborted
      paused.driver.unpause(paused.pause)
    | _SnapshotDone | _SnapshotAborted | let _: _SnapshotFailed => None
    end

  fun ref _fail(work: _SnapshotWorking, reason: String): String =>
    _digest = None
    _state = _SnapshotFailed(reason)
    if _policy isnt _CallerPause then work.driver.unpause(work.pause) end
    reason

// Streaming restore calls StateCodec.decode on unverified bytes before
// the trailing SHA-256 and EOF check. Restored state stays private until
// finish succeeds. Decode or load can fail on corrupted body bytes before
// finish runs.
class _Restore
  let _max_entries: USize
  let _max_bytes: USize
  var _meta: (_ImageMeta | None) = None
  var _digest: (_Bytes | None) = None
  var _state: _RestoreState

  new _create(
    loading: _RestoreLoading,
    max_entries: USize,
    max_bytes: USize)
  =>
    _state = loading
    _max_entries = max_entries
    _max_bytes = max_bytes

  fun meta(): (_ImageMeta | None) => _meta
  fun digest(): (_Bytes | None) => _digest

  fun ref step(): (_StepProgress | _Driver iso^ | String) =>
    let work =
      match \exhaustive\ _state
      | let active: _RestoreLoading => active
      | _RestoreDone => return "checkpoint / read / restore already finished"
      | _RestoreAborted => return "checkpoint / read / restore aborted"
      | let failed: _RestoreFailed => return failed.reason
      end
    var progressed: Bool = false
    var entries_done: USize = 0
    var bytes_done: USize = 0
    while work.stage < work.stage_count do
      if _StepBudget.exhausted(
        progressed, entries_done, bytes_done, _max_entries, _max_bytes)
      then
        return _StepProgress
      end
      if work.remaining == 0 then
        match \exhaustive\ work.reader.section()
        | let count: U64 =>
          progressed = true
          bytes_done =
            _StepBudget.add(
              bytes_done, _Image.section_header_size(), _max_bytes)
          if count == 0 then
            work.stage = work.stage + 1
            continue
          end
          work.remaining = count
        | let problem: _ImageError =>
          return _fail(_CheckpointError.image("checkpoint / read", problem))
        end
      end
      while work.remaining > 0 do
        if _StepBudget.exhausted(
          progressed, entries_done, bytes_done, _max_entries, _max_bytes)
        then
          return _StepProgress
        end
        (let key, let data, let err) = work.reader.entry()
        match err
        | let problem: _ImageError =>
          return _fail(_CheckpointError.image("checkpoint / read", problem))
        end
        match work.load(work.stage, key, data)
        | let reason: String => return _fail(reason)
        end
        work.remaining = work.remaining - 1
        progressed = true
        entries_done = entries_done + 1
        let entry_bytes: USize =
          _Image.entry_header_size() + key.size() + data.size()
        bytes_done = _StepBudget.add(bytes_done, entry_bytes, _max_bytes)
      end
      work.stage = work.stage + 1
    end
    match work.reader.finish()
    | let problem: _ImageError =>
      return _fail(_CheckpointError.image("checkpoint / read", problem))
    end
    if not work.valid_windows() then
      return _fail("checkpoint / read / incomplete window state")
    end
    let actual_digest = work.reader.digest()
    match work.expected_digest
    | let expected: _Bytes =>
      match actual_digest
      | let actual: _Bytes =>
        if not _DigestBytes.equal(actual, expected) then
          return _fail("checkpoint / read / digest mismatch")
        end
      else
        _Unreachable()
        return _fail("checkpoint / read / digest mismatch")
      end
    end
    try
      let restored = work.take_driver()?
      _meta = work.reader.meta()
      _digest = actual_digest
      _state = _RestoreDone
      consume restored
    else
      _Unreachable()
      _fail("checkpoint / read / missing driver")
    end

  fun ref abort() =>
    match \exhaustive\ _state
    | let _: _RestoreLoading => _state = _RestoreAborted
    | _RestoreDone | _RestoreAborted | let _: _RestoreFailed => None
    end

  fun ref _fail(reason: String): String =>
    _state = _RestoreFailed(reason)
    reason
