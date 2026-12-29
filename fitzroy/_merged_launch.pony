interface val _MergedLaunch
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
