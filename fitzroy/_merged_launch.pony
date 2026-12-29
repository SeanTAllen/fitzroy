interface val _MergedLaunch
  fun endpoints(): (_MergedEndpoints | String)
  fun val bind(): (_Head, _Head)

class val _MergedDirect[A: Any val] is _MergedLaunch
  let _path: _MergedPath[A]
  let _output: TCPSinkConfig[A]

  new val create(path: _MergedPath[A], output: TCPSinkConfig[A]) =>
    _path = path
    _output = output

  fun endpoints(): (_MergedEndpoints | String) =>
    if not _Address(_output._address()) then
      return "expected numeric sink IP address"
    end
    if _output._service() == 0 then return "sink port must be nonzero" end
    _path.endpoints(_output._address(), _output._service())

  fun val bind(): (_Head, _Head) =>
    _path.bind(_Write[A](_output._encode_with()))
