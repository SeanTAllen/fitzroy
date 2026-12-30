interface val _MergedLaunch
  fun describe(codecs: _Registrations, shared: _Coverage)
    : (_MergeBranches | String)

  fun val before(cut: _Cut): _Head ?
  fun val after(cut: _Cut, limit: USize): _MergeHeads ?
  fun partitions(side: (_InputSide | None)): _Partitions
  fun endpoints(): (_MergedEndpoints | String)
  fun val bind(): (_Head, _Head)

class val _MergedDirect[A: Any val] is _MergedLaunch
  let _path: _MergedPath[A]
  let _output: TCPSinkConfig[A]
  let _rest: Array[TCPSinkConfig[A]] val

  new val create(
    path: _MergedPath[A],
    output: TCPSinkConfig[A],
    rest: Array[TCPSinkConfig[A]] val = [])
  =>
    _rest = rest
    _path = path
    _output = output

  fun partitions(side: (_InputSide | None)): _Partitions =>
    (let left, let right) = _path.prefixes()
    _Partitions.merged(left, right, _path.position(), side)

  fun endpoints(): (_MergedEndpoints | String) =>
    let extra =
      match \exhaustive\ _Outputs.validate[A](_output, _rest)
      | let reason: String => return reason
      | let sinks: _ExtraSinks => sinks
      end
    match \exhaustive\ _path.endpoints(_output._address(), _output._service())
    | let reason: String => reason
    | (let left: _Endpoints, let right: _Endpoints) =>
      if extra.size() == 0 then (left, right)
      else (left.with_sinks(extra), right)
      end
    end

  fun val bind(): (_Head, _Head) =>
    _path.bind(_Outputs.bind[A](_output, _rest))

  fun describe(codecs: _Registrations, shared: _Coverage)
    : (_MergeBranches | String)
  =>
    _path.describe(codecs, shared)

  fun val before(cut: _Cut): _Head ? => _path.before(cut)?

  fun val after(cut: _Cut, limit: USize): _MergeHeads ? =>
    _path.after(cut, limit, _Outputs.bind[A](_output, _rest))?
