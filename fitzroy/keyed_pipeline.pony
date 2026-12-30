class val KeyedPipeline[A: Any val, R: SourceMode = Plain]
  """
  A pipeline that needs a computation or window for the selected key.
  """
  let _name: String
  let _path: _Path[A]
  let _key: KeyExtractor[A]
  let _scope: _Scope

  new val _create(
    name: String,
    path: _Path[A],
    key: KeyExtractor[A],
    scope: _Scope = _Global)
  =>
    _scope = scope
    _name = name
    _path = path
    _key = key

  fun to[B: Any val, S: Any ref](
    computation: StateComputation[A, B, S],
    max_keys: USize,
    state_codec: (StateCodec[S] | None) = None)
    : Pipeline[B, R]
  =>
    """
    Add a stage with room for max_keys distinct keys. Zero prevents
    startup. At capacity, an existing key still works. A new key stops
    the run before the stage creates state for it. Supply state_codec
    to encode and restore this stage's state for checkpoints. Omitting
    state_codec prevents startup in recoverable runs. Fitzroy does not
    call state_codec in runs without checkpoints.
    """
    Pipeline[B, R]._from(
      _name,
      _Via[A, B, S](_path, _key, computation, max_keys, state_codec, _scope))

  fun to_window[B: Any val, S: Any ref](
    windows: Windows[A, B, S],
    max_keys: USize,
    state_codec: (StateCodec[S] | None) = None)
    : Pipeline[B, R]
  =>
    """
    Group each key by count or time. Allow at most max_keys retained
    keys. Only ephemeral windows release keys during a run. Use one
    window stage on one worker. For replay, use an aligned range,
    count or ephemeral window with an event time decoder. Use a raw
    TCP sink or a committed sink. Supply a codec for the accumulator.
    Replay checks each ephemeral key on its own updates and at END.
    A result can feed another computation or a sink.
    """
    Pipeline[B, R]._from(
      _name,
      _WindowPath[A, B, S](
        _path, _key, windows, max_keys, state_codec, _scope))

  fun val merge[B: Any val](other: KeyedPipeline[B, R])
    : MergedKeyedPipeline[A, B, R]
  =>
    """
    Share the next state computation with another keyed input. Each
    input selects its own key. Equal keys share state across inputs.
    If either input uses collect, both must use collect. The same
    rule applies to local_collect.
    Use two plain TCP sources without window stages. On two workers,
    use global selectors at the merge and local state before it.
    The shared stages finish each frame before switching inputs.
    """
    MergedKeyedPipeline[A, B, R]._create(this, other)

  fun _prefix(): _PartitionPath => _path

  fun _endpoint(host: String, port: U16): (_Endpoints | String) =>
    match _path.issue()
    | let reason: String => return reason
    end
    if _path.windowed() then return "merge does not support windows" end
    if not _Address(_path.address()) then
      return "expected numeric source IP address"
    end
    try
      _Endpoints(
        _name,
        _path.address(),
        _path.service(),
        _path.framing()?,
        host,
        port)
    else
      "header size must be 1 to " + _Limits.bytes().string()
    end

  fun _collect_scope(): (_Scope | None) =>
    if _key is _CollectKey[A] then _scope end

  fun _branch(codecs: _Registrations, side: _InputSide)
    : (_BranchEdges | String)
  =>
    if _scope is _WorkerLocal then
      return side.label() + " / merge requires a global selector"
    end
    _PrepareMerge.branch[A](_path, codecs, side)

  fun val _sender(cut: _Cut): _Head ? => _path.before(cut)?

  fun val _receiver(cut: _Cut, limit: USize, dest: _Step[A]): _RemoteHead ? =>
    let frame: _MergeFrame = _MergeFrame(limit)
    let input = _path.after(cut, _ForwardMerge[A](frame, dest))?
    _RemoteHead(input, frame)

  fun _selector(): KeyExtractor[A] => _key

  fun val _bind_branch(dest: _Step[A]): _Head =>
    _path.bind(dest where slots = _BoundKeys)
