class val _CommittedRoutes
  let _terminal: _CommittedDefinition
  let edges: Array[_Edge] val

  new val create(terminal: _CommittedDefinition, edges': Array[_Edge] val) =>
    _terminal = terminal
    edges = edges'

  fun preferred(): USize => _RouteEdges.preferred(edges)

  fun cut(index: USize): _CommittedCut ? =>
    _CommittedCut(_terminal, _Cut(edges, index)?)

// Unbound cuts register slots with the caller. A checkpointed driver
// must own its slots for its entire lifetime.
type _CutTarget is (Array[_StateSlot] | _CommittedCoordSpec)

class val _CommittedCut
  let _terminal: _CommittedDefinition
  let _cut: _Cut

  new val create(terminal: _CommittedDefinition, cut: _Cut) =>
    _terminal = terminal
    _cut = cut

  fun one_per_frame(): Bool => _cut.one_per_frame

  fun connector(
    epoch: U64,
    base_frame: U64,
    target: _CutTarget)
    : _Driver ?
  =>
    let slots = _slots(epoch, target, _CoordConnectorRole)?
    let head = _terminal.before(_cut, slots, epoch)?
    _Driver(head, base_frame, _binding(target, slots, epoch))

  fun listener(
    epoch: U64,
    base_frame: U64,
    target: _CutTarget)
    : _Driver ?
  =>
    let slots = _slots(epoch, target, _CoordListenerRole)?
    let head = _terminal.after(_cut, slots, base_frame, epoch)?
    _Driver.inbound(head, _binding(target, slots, epoch), true)

  fun _slots(epoch: U64, target: _CutTarget, role: _CoordRole)
    : Array[_StateSlot] ?
  =>
    if epoch == 0 then error end
    match \exhaustive\ target
    | let slots: Array[_StateSlot] => slots
    | let job: _CommittedCoordSpec =>
      if (job.cut isnt this) or (job.role isnt role) then error end
      Array[_StateSlot](job.limits.size())
    end

  fun _binding(target: _CutTarget, slots: Array[_StateSlot], epoch: U64)
    : (_CheckpointBinding | None)
  =>
    match \exhaustive\ target
    | let job: _CommittedCoordSpec =>
      _CheckpointBinding.committed(job, slots, epoch)
    | let _: Array[_StateSlot] => None
    end

class _PackCommitted[A: Any val] is _Step[A]
  embed _send: _Transfer
  let _codec: Codec[A]

  new create(codec: Codec[A], epoch: U64) ? =>
    _send = _Transfer.for_epoch(epoch)?
    _codec = codec

  fun key_counts(out: Array[USize] iso): Array[USize] iso^ =>
    consume out

  fun ref apply(input: A, frame: U64): _Result =>
    match \exhaustive\ _EncodeOutput[A](_codec, input)
    | let chunks: Array[ByteSeq] val =>
      _send(chunks, frame where encoded = true)
    | let reason: String => reason
    end
