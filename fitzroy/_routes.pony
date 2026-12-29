primitive _RouteEdges
  fun apply[A: Any val](
    path: _Path[A],
    codecs: _Registrations,
    encoded: Bool = true)
    : (Array[_Edge] | String)
  =>
    let coverage: _Coverage = _Coverage
    match path.issue()
    | let reason: String => return reason
    end
    match coverage.check(codecs)
    | let reason: String => return reason
    end
    match path.describe(coverage)
    | let reason: String => return reason
    end
    if encoded then coverage.raw(_Encoded) end
    coverage.edges

  fun preferred(edges: Array[_Edge] val): USize =>
    // A local prefix stays with the source through filters and expansions.
    // Without one, split before the first expansion or after key selection.
    var local_prefix = false
    for (i, edge) in edges.pairs() do
      match edge.kind
      | let stage: _Computed =>
        match stage.scope
        | _WorkerLocal => local_prefix = true
        | _Global =>
          if local_prefix or (edge.position == 1) then return i - 1 end
          return 1
        end
      | _Encoded if local_prefix => return i
      end
    end
    // A group encodes on the sink worker. Keep a local prefix on the
    // source worker by sending the final typed result across the cut.
    if local_prefix then edges.size() - 1 else 1 end

  fun one_per_frame(edges: Array[_Edge] val, index: USize): Bool =>
    // A keyed stage yields one value. Other stages can filter or expand.
    var selected = false
    for (i, item) in edges.pairs() do
      if i > index then break end
      if item.computed() and (not selected) then return false end
      selected = item.kind is _Selected
    end
    true

class val _Routes
  let _launch: _Launch
  let edges: Array[_Edge] val

  new val create(launch: _Launch, edges': Array[_Edge] val) =>
    _launch = launch
    edges = edges'

  fun preferred(): USize => _RouteEdges.preferred(edges)

  fun one_per_frame(index: USize): Bool =>
    _RouteEdges.one_per_frame(edges, index)

  fun val sender(index: USize): _Driver ? =>
    _Driver(_launch.before(_Cut(edges, index)?)?)

  fun val before(
    index: USize,
    slots: (Array[_StateSlot] | None) = None,
    epoch: (U64 | None) = None)
    : _Head ?
  =>
    _launch.before(_Cut(edges, index)?, slots, epoch)?

  fun val receiver(
    index: USize,
    slots: (Array[_StateSlot] | None) = None,
    base_frame: U64 = 0,
    expected_epoch: (U64 | None) = None)
    : _Inbound ?
  =>
    _launch.after(_Cut(edges, index)?, slots, base_frame, expected_epoch)?

class val _Cut
  let edge: _Edge
  let _labels: Array[String] val
  let one_per_frame: Bool

  new val create(edges: Array[_Edge] val, index: USize) ? =>
    edge = edges(index)?
    one_per_frame = _RouteEdges.one_per_frame(edges, index)
    let labels = recover trn Array[String] end
    for item in edges.values() do
      match item.kind
      | let stage: _Computed =>
        labels.push(_StageLabel(item.position, stage.name))
      end
    end
    _labels = consume labels

  fun label(position: USize): String =>
    try _labels(position - 1)?
    else
      _Unreachable()
      ""
    end
