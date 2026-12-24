use net = "net"

interface val _Launch
  fun val before(edge: _Edge): _Head ?
  fun val after(edge: _Edge): _Head ?
  fun apply(env: Env, name: String)
  fun edges(codecs: _Registrations): (Array[_Edge] | String)

class val _Direct[A: Any val] is _Launch
  let _name: String
  let _input: _Path[A]
  let _output: TCPSinkConfig[A]

  new val create(name: String, input: _Path[A], output: TCPSinkConfig[A]) =>
    _name = name
    _input = input
    _output = output

  fun val before(edge: _Edge): _Head ? =>
    if edge.kind is _Encoded then
      _input.bind(_PackOutput[A](_output._encode_with()), true)
    else
      _input.before(edge)?
    end

  fun val after(edge: _Edge): _Head ? =>
    if edge.kind is _Encoded then
      _Unpack[_Bytes](edge, _OutputBytes)?
    else
      _input.after(edge, _Write[A](_output._encode_with()))?
    end

  fun edges(codecs: _Registrations): (Array[_Edge] | String) =>
    let coverage: _Coverage = _Coverage
    match _input.issue()
    | let reason: String => return reason
    end
    match coverage.check(codecs)
    | let reason: String => return reason
    end
    match _input.describe(coverage)
    | let reason: String => return reason
    end
    coverage.raw(_Encoded)
    coverage.edges

  fun apply(env: Env, name: String) =>
    let label: String val = name + " / " + _name
    match _input.issue()
    | let reason: String =>
      env.err.print(label + " / config / " + reason)
      env.exitcode(1)
      return
    end
    if not _Address(_input.address()) then
      env.err.print(label + " / config / expected numeric source IP address")
      env.exitcode(1)
    elseif not _Address(_output._address()) then
      env.err.print(label + " / config / expected numeric sink IP address")
      env.exitcode(1)
    elseif _output._service() == 0 then
      env.err.print(label + " / config / sink port must be nonzero")
      env.exitcode(1)
    else
      try
        _Run[A](env, label, _input, _output, _input.framing()?)
      else
        let limit = _Limits.bytes().string()
        env.err.print(label + " / config / header size must be 1 to " + limit)
        env.exitcode(1)
      end
    end

primitive _Address
  fun apply(host: String): Bool =>
    (not host.contains("\x00")) and
      (net.DNS.is_ip4(host) or net.DNS.is_ip6(host))
