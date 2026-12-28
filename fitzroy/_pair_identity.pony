class val _PairIdentity
  let role: _CoordRole
  let description: String
  let spec_digest: _Bytes

  new val _create(
    role': _CoordRole,
    disk: String,
    receiver: _Bytes,
    schema: String)
    ?
  =>
    role = role'
    description = _CommittedDescribe(disk, receiver, schema)?
    spec_digest = _DigestBytes.sha256(description)?

class val _PairDeclaration
  let name: String
  let revision: String
  let source: String
  let desc: _ReplaySourceDesc
  let stages: Array[_CheckpointStage] val
  let receiver: _Bytes
  let schema: String
  let routes: _CommittedRoutes
  let index: USize
  let identity: _PairIdentity

  new val _create(
    name': String,
    revision': String,
    source': String,
    desc': _ReplaySourceDesc,
    stages': Array[_CheckpointStage] val,
    role: _CoordRole,
    receiver': _Bytes,
    schema': String,
    routes': _CommittedRoutes,
    index': USize)
    ?
  =>
    name = name'
    revision = revision'
    source = source'
    desc = desc'
    stages = stages'
    receiver = receiver'
    schema = schema'
    routes = routes'
    index = index'
    let disk =
      _CoordinatedDescribe(name, revision, source, desc, role, index, stages)?
    identity = _PairIdentity._create(role, disk, receiver, schema)?
