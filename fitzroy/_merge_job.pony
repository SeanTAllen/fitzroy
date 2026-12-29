type _BranchEdges is Array[_Edge] val
type _MergeBranches is (_BranchEdges, _BranchEdges)

class val _MergeJob
  let launch: _MergedLaunch
  let endpoints: _Endpoints
  let right: _Endpoints
  let cut: _Cut
  let description: String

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
    description = _Describe.merged(name, revision, inputs, branches, shared)?

  fun val sender(): _Driver ? => _Driver(launch.before(cut)?)

  fun val receiver(): _MergeHeads ? => launch.after(cut)?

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
    var multiple = false
    for edge in edges.values() do
      match edge.kind
      | let stage: _Computed =>
        match \exhaustive\ stage.scope
        | _Global =>
          return side.label() + " / " + _StageLabel(edge.position, stage.name) +
            "merge requires worker-local state before the shared stage"
        | _WorkerLocal => None
        | None => multiple = stage.limit > 1
        end
      end
    end
    if multiple and (side is _LeftInput) then
      return "left / merge requires at most one transfer per input frame"
    end
    edges

// The wire sequence advances on left transfers. The shared frame number
// advances on both inputs, including right frames with no outputs.
class _MergeFrame
  var number: U64 = 0

class _ForwardMerge[A: Any val] is _Step[A]
  let _frame: _MergeFrame
  let _dest: _Step[A]

  new create(frame: _MergeFrame, dest: _Step[A]) =>
    _frame = frame
    _dest = dest

  fun ref apply(input: A, frame: U64): _Result => _dest(input, _frame.number)

class _RemoteHead is _Head
  let _input: _Inbound
  let _frame: _MergeFrame
  var sequence: U64 = 0

  new create(input: _Inbound, frame: _MergeFrame) =>
    _input = input
    _frame = frame

  fun original_frame(): U64 => _input.original_frame()

  fun ref apply(input: _Bytes, frame: U64): _Result =>
    try sequence = sequence +? 1
    else return "peer / transfer count overflow"
    end
    _frame.number = frame
    _input.advance_floor(_input.original_frame())
    _input(input, sequence)

class _MergeHeads
  let left: _RemoteHead
  let right: _Head

  new create(a: _RemoteHead, b: _Head) =>
    left = a
    right = b
