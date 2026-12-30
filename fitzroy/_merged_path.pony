use c = "collections"

type _MergedEndpoints is (_Endpoints, _Endpoints)

interface val _MergedPath[A: Any val]
  fun describe(codecs: _Registrations, shared: _Coverage)
    : (_MergeBranches | String)

  fun val before(cut: _Cut): _Head ?
  fun val after(cut: _Cut, limit: USize, dest: _Step[A]): _MergeHeads ?
  fun prefixes(): (_PartitionPath, _PartitionPath)
  fun position(): USize
  fun endpoints(host: String, port: U16): (_MergedEndpoints | String)
  fun val bind(dest: _Step[A]): (_Head, _Head)

class val _KeyedMerge[
  A: Any val,
  B: Any val,
  C: Any val,
  S: Any ref,
  R: SourceMode]
  is _MergedPath[C]
  let _left: KeyedPipeline[A, R]
  let _right: KeyedPipeline[B, R]
  let _computation: StateComputation[(A | B), C, S]
  let _limit: USize

  new val create(
    left: KeyedPipeline[A, R],
    right: KeyedPipeline[B, R],
    computation: StateComputation[(A | B), C, S],
    limit: USize)
  =>
    _left = left
    _right = right
    _computation = computation
    _limit = limit

  fun prefixes(): (_PartitionPath, _PartitionPath) =>
    (_left._prefix(), _right._prefix())

  fun position(): USize => 1

  fun endpoints(host: String, port: U16): (_MergedEndpoints | String) =>
    let left =
      match \exhaustive\ _left._endpoint(host, port)
      | let reason: String => return "left / " + reason
      | let config: _Endpoints => config
      end
    let right =
      match \exhaustive\ _right._endpoint(host, port)
      | let reason: String => return "right / " + reason
      | let config: _Endpoints => config
      end
    if _left._collect_scope() isnt _right._collect_scope() then
      return "merge requires matching collect selectors"
    end
    if (left.port != 0) and (left.port == right.port) and
      (left.host == right.host)
    then
      return "merge requires distinct source endpoints"
    end
    if _limit == 0 then
      return "shared / " + _StageLabel(1, _computation.name()) +
        "max_keys must be positive"
    end
    (left, right)

  fun describe(codecs: _Registrations, shared: _Coverage)
    : (_MergeBranches | String)
  =>
    let left =
      match \exhaustive\ _left._branch(codecs, _LeftInput)
      | let reason: String => return reason
      | let a: _BranchEdges => a
      end
    let right =
      match \exhaustive\ _right._branch(codecs, _RightInput)
      | let reason: String => return reason
      | let b: _BranchEdges => b
      end
    let stage =
      _Computed(
        _computation.name(),
        _limit,
        _Global,
        _left._collect_scope() is _Global)
    if not shared.add[C](1, stage) then
      return "shared / " + _StageLabel(1, stage.name) + "missing codec"
    end
    (left, right)

  fun val before(cut: _Cut): _Head ? => _left._sender(cut)?

  fun val after(cut: _Cut, limit: USize, dest: _Step[C]): _MergeHeads ? =>
    (let left, let right) = _select(dest)
    _MergeHeads(_left._receiver(cut, limit, left)?, _right._bind_branch(right))

  fun val bind(dest: _Step[C]): (_Head, _Head) =>
    (let left, let right) = _select(dest)
    (_left._bind_branch(left), _right._bind_branch(right))

  fun val _select(dest: _Step[C]): (_Step[A], _Step[B]) =>
    let table = _KeyTable[(A | B), C, S](_computation, _limit, dest)
    let left = _Select[A, B, C, S](_left._selector(), table, _LeftInput)
    let right = _Select[B, A, C, S](_right._selector(), table, _RightInput)
    (left, right)

class _KeyTable[A: Any val, B: Any val, S: Any ref]
  let _computation: StateComputation[A, B, S]
  let _limit: USize
  let _dest: _Step[B]
  let _label: String
  embed states: c.Map[String, S] = c.Map[String, S]

  new create(
    computation: StateComputation[A, B, S],
    limit: USize,
    dest: _Step[B])
  =>
    _computation = computation
    _limit = limit
    _dest = dest
    _label = "shared / " + _StageLabel(1, computation.name())

  fun key_counts(out: Array[USize] iso): Array[USize] iso^ =>
    out.push(states.size())
    _dest.key_counts(consume out)

  fun ref selected(input: A, key: String, frame: U64): _Result =>
    if key.size() > _Limits.bytes() then
      return _label + "key too large"
    end
    let computation = _computation
    let state =
      try states(key)?
      else
        if states.size() >= _limit then
          return _label + "key limit " + _limit.string()
        end
        // A short key can keep the entire receive buffer alive.
        let stored: String val = key.clone()
        states.insert(stored, computation.initial_state())
      end
    try _dest(computation(input, state)?, frame)
    else
      _label + "computation failed"
    end

// Select the key before widening the value. Both branches can carry
// the same type and use different key extractors.
class _Select[A: Any val, B: Any val, C: Any val, S: Any ref] is _Step[A]
  let _key: KeyExtractor[A]
  let _table: _KeyTable[(A | B), C, S]
  let _side: _InputSide

  new create(
    key: KeyExtractor[A],
    table: _KeyTable[(A | B), C, S],
    side: _InputSide)
  =>
    _key = key
    _table = table
    _side = side

  fun key_counts(out: Array[USize] iso): Array[USize] iso^ =>
    // Both lanes reach this table. Count it once after the right prefix.
    if _side is _LeftInput then consume out
    else _table.key_counts(consume out)
    end

  fun ref apply(input: A, frame: U64): _Result =>
    _table.selected(input, _key(input), frame)

class val _MergedSplit[A: Any val, B: Any val] is _MergedPath[B]
  let _path: _MergedPath[A]
  let _computation: StatelessComputation[A, B]
  let _limit: USize
  let _position: USize

  new val create(
    path: _MergedPath[A],
    computation: StatelessComputation[A, B],
    limit: USize)
  =>
    _path = path
    _computation = computation
    _limit = limit
    _position = path.position() + 1

  fun prefixes(): (_PartitionPath, _PartitionPath) => _path.prefixes()

  fun position(): USize => _position

  fun endpoints(host: String, port: U16): (_MergedEndpoints | String) =>
    match \exhaustive\ _path.endpoints(host, port)
    | let reason: String => reason
    | (let left: _Endpoints, let right: _Endpoints) =>
      if _limit == 0 then
        "shared / " + _StageLabel(_position, _computation.name()) +
          "max_outputs must be positive"
      else
        (left, right)
      end
    end

  fun describe(codecs: _Registrations, shared: _Coverage)
    : (_MergeBranches | String)
  =>
    match \exhaustive\ _path.describe(codecs, shared)
    | let reason: String => reason
    | let pair: _MergeBranches =>
      let stage = _Computed(_computation.name(), _limit)
      if shared.add[B](_position, stage) then pair
      else
        "shared / " + _StageLabel(_position, stage.name) + "missing codec"
      end
    end

  fun val before(cut: _Cut): _Head ? => _path.before(cut)?

  fun val after(cut: _Cut, limit: USize, dest: _Step[B]): _MergeHeads ? =>
    let step = _Expand[A, B].merged(_computation, _limit, _position, dest)
    _path.after(cut, limit, step)?

  fun val bind(dest: _Step[B]): (_Head, _Head) =>
    _path.bind(_Expand[A, B].merged(_computation, _limit, _position, dest))
