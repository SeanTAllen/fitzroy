use buffered = "buffered"
use m = "msgpack"

class val _Job
  let endpoints: _Endpoints
  let routes: _Routes
  let description: String

  new val create(
    name: String,
    revision: String,
    endpoints': _Endpoints,
    routes': _Routes)
    ?
  =>
    endpoints = endpoints'
    routes = routes'
    description = _Describe(name, revision, endpoints, routes)?

// Only the description crosses the wire. The revision identifies behavior
// that stage names and codec schemas cannot describe.
primitive _Describe
  fun apply(name: String, revision: String, config: _Endpoints, routes: _Routes)
    : String ?
  =>
    let out: buffered.Writer = buffered.Writer
    let many = config.extra.size() > 0
    m.MessagePackEncoder.array(out, if many then 15 else 14 end)
    m.MessagePackEncoder.uint(out, _Wire.version())
    _bin(out, name)?
    _bin(out, revision)?
    _endpoint(out, config)?
    m.MessagePackEncoder.uint(out, 1) // Placement policy version.
    m.MessagePackEncoder.uint(out, routes.preferred().u64())
    if routes.edges.size() > _Limits.description() then error end
    var stages: U64 = 0
    for edge in routes.edges.values() do
      if edge.computed() then stages = stages + 1 end
    end
    m.MessagePackEncoder.uint(out, stages)
    m.MessagePackEncoder.array(out, routes.edges.size().u32())
    for edge in routes.edges.values() do _edge(out, edge)? end
    if many then
      if config.extra.size() > _Limits.description() then error end
      _extra(out, config)?
    end
    if out.size() > _Limits.description() then error end
    _finish(out)

  fun _finish(out: buffered.Writer): String =>
    let bytes = recover trn String(out.size()) end
    for chunk in out.done().values() do bytes.append(chunk) end
    consume bytes

  fun _edge(out: buffered.Writer, edge: _Edge) ? =>
    let kind: U64 =
      match \exhaustive\ edge.kind
      | _Body => 1
      | _Decoded => 2
      | _Selected => 3
      | let stage: _Computed =>
        if stage.scope is _WorkerLocal then
          if stage.collect then 8 else 6 end
        elseif stage.collect then 7
        else 4
        end
      | _Encoded => 5
      end
    m.MessagePackEncoder.array(out, if edge.computed() then 5 else 3 end)
    m.MessagePackEncoder.uint(out, kind)
    m.MessagePackEncoder.uint(out, edge.position.u64())
    _bin(out, edge.schema)?
    match edge.kind
    | let stage: _Computed =>
      _bin(out, stage.name)?
      m.MessagePackEncoder.uint(out, stage.limit.u64())
    end

  fun _bin(out: buffered.Writer, bytes: String) ? =>
    if out.size() > _Limits.description() then error end
    if bytes.size() > (_Limits.description() - out.size()) then error end
    m.MessagePackEncoder.bin(out, bytes)?

  fun _endpoint(out: buffered.Writer, config: _Endpoints) ? =>
    _bin(out, config.source)?
    _bin(out, config.host)?
    m.MessagePackEncoder.uint(out, config.port.u64())
    _bin(out, config.destination)?
    m.MessagePackEncoder.uint(out, config.service.u64())
    match \exhaustive\ config.framing
    | None =>
      m.MessagePackEncoder.uint(out, 0)
      m.MessagePackEncoder.uint(out, 4)
    | (let size: USize, _) =>
      m.MessagePackEncoder.uint(out, 1)
      m.MessagePackEncoder.uint(out, size.u64())
    end

  fun _extra(out: buffered.Writer, config: _Endpoints) ? =>
    m.MessagePackEncoder.array(out, config.extra.size().u32())
    for (host, port) in config.extra.values() do
      m.MessagePackEncoder.array(out, 2)
      _bin(out, host)?
      m.MessagePackEncoder.uint(out, port.u64())
      if out.size() > _Limits.description() then error end
    end

  fun merged(
    name: String,
    revision: String,
    inputs: _MergedEndpoints,
    branches: _MergeBranches,
    shared: _BranchEdges,
    expanding: Bool)
    : String ?
  =>
    (let left, let right) = inputs
    (let a, let b) = branches
    let out: buffered.Writer = buffered.Writer
    m.MessagePackEncoder.array(out, 10)
    m.MessagePackEncoder.uint(out, _Wire.version())
    _bin(out, if expanding then "merge/2" else "merge/1" end)?
    _bin(out, name)?
    _bin(out, revision)?
    m.MessagePackEncoder.array(out, 7)
    _endpoint(out, left)?
    m.MessagePackEncoder.array(out, 7)
    _endpoint(out, right)?
    _extra(out, left)?
    _stages(out, a)?
    _stages(out, b)?
    _stages(out, shared)?
    if out.size() > _Limits.description() then error end
    _finish(out)

  fun _stages(out: buffered.Writer, edges: _BranchEdges) ? =>
    if edges.size() > _Limits.description() then error end
    m.MessagePackEncoder.array(out, edges.size().u32())
    for edge in edges.values() do _edge(out, edge)? end
