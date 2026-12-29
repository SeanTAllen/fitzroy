class val _WindowPath[A: Any val, B: Any val, S: Any ref] is _Path[B]
  let _path: _Path[A]
  let _key: KeyExtractor[A]
  let _windows: RangeWindows[A, B, S]
  let _limit: USize

  new val create(
    path: _Path[A],
    key: KeyExtractor[A],
    windows: RangeWindows[A, B, S],
    limit: USize)
  =>
    _path = path
    _key = key
    _windows = windows
    _limit = limit

  fun address(): String => _path.address()
  fun service(): U16 => _path.service()
  fun framing(): _Framing ? => _path.framing()?
  fun source_desc(): _SourceDesc ? => _path.source_desc()?
  fun windowed(): Bool => true
  fun position(): USize => _path.position() + 1

  fun _label(): String =>
    _StageLabel(position(), _windows._aggregation().name())

  fun issue(): (String | None) =>
    match _path.issue()
    | let reason: String => return reason
    end
    if _path.windowed() then
      _label() + "only one window stage is supported"
    elseif _limit == 0 then
      _label() + "max_keys must be positive"
    elseif (_windows._range() == 0) or
      (_windows._range() > (U64.max_value() / 4))
    then
      _label() + "invalid window range"
    end

  fun describe(coverage: _Coverage): String =>
    _label() + "windows require one worker"

  fun checkpoint(stages: Array[_CheckpointStage]): String =>
    _label() + "windows require a plain TCP source"

  fun val bind(
    dest: _Step[B],
    cut: (_Cut | None) = None,
    slots: (Array[_StateSlot] | None) = None,
    clock: (_FrameTime | None) = None)
    : _Head
  =>
    let stamp: _FrameTime = _FrameTime
    let step =
      _WindowStep[A, B, S](
        _key, _windows, _limit, _label(), stamp, dest)
    _WindowHead(_path.bind(step where clock = stamp), step)

  fun val before(
    cut: _Cut,
    slots: (Array[_StateSlot] | None) = None,
    epoch: (U64 | None) = None)
    : _Head ?
  =>
    error

  fun val after(
    cut: _Cut,
    dest: _Step[B],
    slots: (Array[_StateSlot] | None) = None,
    base_frame: U64 = 0,
    expected_epoch: (U64 | None) = None)
    : _Inbound ?
  =>
    error
