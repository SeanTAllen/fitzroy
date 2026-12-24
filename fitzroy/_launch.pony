use net = "net"

interface val _Launch
  fun val before(edge: _Edge): _Head ?
  fun val after(edge: _Edge): _Head ?
  fun apply(env: Env, name: String)
  fun endpoints(): (_Endpoints | String)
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

  fun endpoints(): (_Endpoints | String) =>
    if not _Address(_input.address()) then
      return "expected numeric source IP address"
    end
    if not _Address(_output._address()) then
      return "expected numeric sink IP address"
    end
    if _output._service() == 0 then return "sink port must be nonzero" end
    try
      _Endpoints(
        _name,
        _input.address(),
        _input.service(),
        _input.framing()?,
        _output._address(),
        _output._service())
    else
      "header size must be 1 to " + _Limits.bytes().string()
    end

  fun apply(env: Env, name: String) =>
    let label: String val = name + " / " + _name
    let error_message =
      match _input.issue()
      | let reason: String => reason
      else
        match \exhaustive\ endpoints()
        | let config: _Endpoints =>
          _Run[A](env, label, _input, _output, config.framing)
          return
        | let reason: String => reason
        end
      end
    env.err.print(label + " / config / " + error_message)
    env.exitcode(1)

class val _Endpoints
  let source: String
  let host: String
  let port: U16
  let framing: _Framing
  let destination: String
  let service: U16

  new val create(
    source': String,
    host': String,
    port': U16,
    framing': _Framing,
    destination': String,
    service': U16)
  =>
    source = source'
    host = host'
    port = port'
    framing = framing'
    destination = destination'
    service = service'

primitive _Address
  fun apply(host: String): Bool =>
    (not host.contains("\x00")) and
      (net.DNS.is_ip4(host) or net.DNS.is_ip6(host))
