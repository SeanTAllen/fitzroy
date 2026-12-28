class val _CommittedRoutes
  let _terminal: _CommittedDefinition
  let edges: Array[_Edge] val

  new val create(terminal: _CommittedDefinition, edges': Array[_Edge] val) =>
    _terminal = terminal
    edges = edges'

  fun preferred(): USize => _RouteEdges.preferred(edges)

  fun cut(index: USize): _CommittedCut ? =>
    _CommittedCut(_terminal, _Cut(edges, index)?)

class val _CommittedCut
  let _terminal: _CommittedDefinition
  let _cut: _Cut

  new val create(terminal: _CommittedDefinition, cut: _Cut) =>
    _terminal = terminal
    _cut = cut

  fun connector(epoch: U64, base_frame: U64, slots: Array[_StateSlot])
    : _Driver ?
  =>
    if epoch == 0 then error end
    _Driver(_terminal.before(_cut, slots, epoch)?, base_frame)

  fun listener(epoch: U64, base_frame: U64, slots: Array[_StateSlot])
    : _Driver ?
  =>
    if epoch == 0 then error end
    let head = _terminal.after(_cut, slots, base_frame, epoch)?
    _Driver.inbound(head where keep_empty = true)

class _PackCommitted[A: Any val] is _Step[A]
  embed _send: _Transfer
  let _codec: Codec[A]

  new create(codec: Codec[A], epoch: U64) ? =>
    _send = _Transfer.for_epoch(epoch)?
    _codec = codec

  fun ref apply(input: A, frame: U64): _Result =>
    match \exhaustive\ _EncodeOutput[A](_codec, input)
    | let chunks: Array[ByteSeq] val =>
      _send(chunks, frame where encoded = true)
    | let reason: String => reason
    end
