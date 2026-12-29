type _BranchEdges is Array[_Edge] val
type _MergeBranches is (_BranchEdges, _BranchEdges)

class val _MergeJob
  let launch: _MergedLaunch
  let endpoints: _Endpoints
  let right: _Endpoints
  let cut: _Cut
  let description: String
  let left_limit: USize

  new val create(
    name: String,
    revision: String,
    launch': _MergedLaunch,
    inputs: _MergedEndpoints,
    branches: _MergeBranches,
    shared: _BranchEdges)
    ?
  =>
    launch = launch'
    (endpoints, right) = inputs
    (let a, _) = branches
    cut = _Cut(a, a.size() - 1)?
    var limit: USize = 1
    for edge in a.values() do
      match edge.kind
      | let stage: _Computed if stage.scope is None => limit = stage.limit
      end
    end
    left_limit = limit
    description =
      _Describe.merged(name, revision, inputs, branches, shared, limit > 1)?

  fun val sender(): _Driver ? => _Driver(launch.before(cut)?)

  fun val receiver(): _MergeHeads ? => launch.after(cut, left_limit)?

primitive _PrepareMerge
  fun apply(
    name: String,
    revision: String,
    launch: _MergedLaunch,
    codecs: _Registrations)
    : (_MergeJob | String)
  =>
    if revision.size() == 0 then return "empty application revision" end
    let inputs =
      match \exhaustive\ launch.endpoints()
      | let problem: String => return problem
      | let pair: _MergedEndpoints => pair
      end
    match \exhaustive\ recover val _layout(launch, codecs) end
    | let problem: String => problem
    | (let branches: _MergeBranches, let stages: _BranchEdges) =>
      try _MergeJob(name, revision, launch, inputs, branches, stages)?
      else "job description too large"
      end
    end

  fun _layout(launch: _MergedLaunch, codecs: _Registrations)
    : ((_MergeBranches, Array[_Edge]) | String)
  =>
    let shared: _Coverage = _Coverage
    match shared.check(codecs)
    | let reason: String => return reason
    end
    match \exhaustive\ launch.describe(codecs, shared)
    | let reason: String => reason
    | let branches: _MergeBranches => (branches, shared.edges)
    end

  fun branch[A: Any val](
    path: _Path[A],
    codecs: _Registrations,
    side: _InputSide)
    : (_BranchEdges | String)
  =>
    let edges: _BranchEdges =
      match \exhaustive\ recover val _RouteEdges[A](path, codecs, false) end
      | let reason: String => return side.label() + " / " + reason
      | let values: _BranchEdges => values
      end
    for edge in edges.values() do
      match edge.kind
      | let stage: _Computed =>
        match \exhaustive\ stage.scope
        | _Global =>
          return side.label() + " / " + _StageLabel(edge.position, stage.name) +
            "merge requires worker-local state before the shared stage"
        | _WorkerLocal => None
        | None => None
        end
      end
    end
    edges

// The wire sequence advances on each left transfer. All values from
// one left frame share a frame number. Each right frame gets its own.
class _MergeFrame
  let limit: USize
  var number: U64 = 0
  var original: U64 = 0
  var emitted: USize = 0

  new create(limit': USize) => limit = limit'

  fun ref admit(frame: U64): Bool =>
    if limit == 1 then return true end
    if emitted == 0 then original = frame end
    if (original != frame) or (emitted >= limit) then return false end
    emitted = emitted + 1
    true

class _ForwardMerge[A: Any val] is _Step[A]
  let _frame: _MergeFrame
  let _dest: _Step[A]

  new create(frame: _MergeFrame, dest: _Step[A]) =>
    _frame = frame
    _dest = dest

  fun key_counts(out: Array[USize] iso): Array[USize] iso^ =>
    _dest.key_counts(consume out)

  fun ref apply(input: A, frame: U64): _Result =>
    if not _frame.admit(frame) then return "peer / invalid continuation" end
    _dest(input, _frame.number)

class _RemoteHead is _Head
  let _input: _Inbound
  let _frame: _MergeFrame
  var sequence: U64 = 0

  new create(input: _Inbound, frame: _MergeFrame) =>
    _input = input
    _frame = frame

  fun key_counts(out: Array[USize] iso): Array[USize] iso^ =>
    _input.key_counts(consume out)

  fun original_frame(): U64 => _input.original_frame()

  fun ref apply(input: _Bytes, frame: U64): _Result =>
    try sequence = sequence +? 1
    else return "peer / transfer count overflow"
    end
    if _frame.emitted == 0 then _frame.number = frame end
    if _frame.limit == 1 then _input.advance_floor(_input.original_frame()) end
    _input(input, sequence)

  fun expanding(): Bool => _frame.limit > 1

  fun ref finish(last: U64, frame: U64): Bool =>
    if (_frame.emitted == 0) or (sequence != last) or
      (_frame.original != frame)
    then
      return false
    end
    _input.advance_floor(frame)
    _frame.emitted = 0
    true

class _MergeHeads
  let left: _RemoteHead
  let right: _Head

  new create(a: _RemoteHead, b: _Head) =>
    left = a
    right = b
