class val _CommittedCoordSpec
  let identity: _PairIdentity
  let role: _CoordRole
  let endpoints: _Endpoints
  let every_frames: U64
  let cut_index: USize
  let stream_id: String
  let receiver: _Bytes
  let schema: String
  let description: String
  let spec_digest: _Bytes
  let wire_description: String
  let limits: Array[USize] val
  let one_per_frame: Bool
  let cut: _CommittedCut

  new val _create(
    d: _PairDeclaration,
    every_frames': U64,
    endpoints': _Endpoints)
    ?
  =>
    identity = d.identity
    role = identity.role
    endpoints = endpoints'
    every_frames = every_frames'
    cut_index = d.index
    stream_id = d.desc.stream_id
    receiver = d.receiver
    schema = d.schema
    description = identity.description
    spec_digest = identity.spec_digest
    // Peers must agree on endpoints, the checkpoint interval and transfer
    // codec schemas. All three can change on restart.
    let wire =
      _CoordinatedDescribe.wire(
        d.name,
        d.revision,
        d.source,
        d.desc,
        every_frames,
        cut_index,
        endpoints,
        d.routes.edges,
        d.stages)?
    wire_description = _CommittedDescribe(wire, receiver, schema)?
    cut = d.routes.cut(cut_index)?
    limits = _CutPartition.limits(d.stages, role, d.routes.edges(cut_index)?)
    one_per_frame = cut.one_per_frame()

  fun binding(cluster_id: _Bytes): _LedgerBinding ? =>
    _LedgerBinding(receiver, cluster_id, stream_id, schema)?

  fun val bind_fresh(epoch: U64): (_Driver iso^ | String) =>
    if epoch == 0 then return "checkpoint / invalid epoch" end
    try
      let driver = _bind_restore(epoch, 0)?
      driver._seal_restore()
      consume driver
    else
      "checkpoint / cannot bind pipeline"
    end

  fun val _bind_restore(epoch: U64, position: U64): _Driver iso^ ? =>
    let spec: _CommittedCoordSpec = this
    let selected = cut
    let side = role
    recover iso
      match \exhaustive\ side
      | _CoordConnectorRole =>
        selected.connector(epoch, position, spec)?
      | _CoordListenerRole =>
        selected.listener(epoch, position, spec)?
      end
    end
