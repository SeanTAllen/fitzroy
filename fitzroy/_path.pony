// Bind from the sink back to preserve the input type of each step.
interface val _Path[A: Any val]
  fun address(): String
  fun service(): U16
  fun framing(): _Framing ?
  fun issue(): (String | None)
  fun position(): USize
  fun describe(coverage: _Coverage): (String | None)
  fun val bind(dest: _Step[A], distributed: Bool = false): _Head
  fun val before(edge: _Edge): _Head ?
  fun val after(edge: _Edge, dest: _Step[A]): _Head ?

class val _Start[A: Any val] is _Path[A]
  let _input: TCPSourceConfig[A]

  new val create(input: TCPSourceConfig[A]) => _input = input

  fun address(): String => _input._address()
  fun service(): U16 => _input._service()
  fun framing(): _Framing ? => _input._framing()?
  fun issue(): (String | None) => None
  fun position(): USize => 0

  fun describe(coverage: _Coverage): (String | None) =>
    coverage.raw(_Body)
    if not coverage.add[A](0, _Decoded) then "input / missing codec" end

  fun val bind(dest: _Step[A], distributed: Bool = false): _Head =>
    _Read[A](_input._decode_with(), dest)

  fun val before(edge: _Edge): _Head ? =>
    match edge.kind
    | _Body => _Pack[_Bytes](edge)?
    | _Decoded => bind(_Pack[A](edge)?, true)
    else error
    end

  fun val after(edge: _Edge, dest: _Step[A]): _Head ? =>
    match edge.kind
    | _Body => _Unpack[_Bytes](edge, bind(dest, true))?
    | _Decoded => _Unpack[A](edge, dest)?
    else error
    end

class val _Via[A: Any val, B: Any val, S: Any ref] is _Path[B]
  let _path: _Path[A]
  let _key: KeyExtractor[A]
  let _computation: StateComputation[A, B, S]
  let _max: USize
  let _position: USize

  new val create(
    path: _Path[A],
    key': KeyExtractor[A],
    computation': StateComputation[A, B, S],
    max_keys: USize)
  =>
    _path = path
    _key = key'
    _computation = computation'
    _max = max_keys
    _position = path.position() + 1

  fun address(): String => _path.address()
  fun service(): U16 => _path.service()
  fun framing(): _Framing ? => _path.framing()?
  fun position(): USize => _position

  fun issue(): (String | None) =>
    match _path.issue()
    | let reason: String => reason
    else
      if _max == 0 then label() + "max_keys must be positive" end
    end

  fun label(): String =>
    _StageLabel(_position, _computation.name())

  fun describe(coverage: _Coverage): (String | None) =>
    match _path.describe(coverage)
    | let reason: String => return reason
    end
    let stage = _Computed(_computation.name(), _max)
    if not (coverage.add[A](_position, _Selected) and
      coverage.add[B](_position, stage))
    then
      _StageLabel(_position, stage.name) + "missing codec"
    end

  fun val bind(dest: _Step[B], distributed: Bool = false): _Head =>
    _path.bind(_Keyed[A, B, S](this, dest, distributed), distributed)

  fun val before(edge: _Edge): _Head ? =>
    if edge.position != _position then return _path.before(edge)? end
    match edge.kind
    | _Selected => _path.bind(_Pack[A](edge, _key)?, true)
    | let stage: _Computed => bind(_Pack[B](edge)?, true)
    else error
    end

  fun val after(edge: _Edge, dest: _Step[B]): _Head ? =>
    if (edge.position == _position) and edge.computed() then
      return _Unpack[B](edge, dest)?
    end
    let keyed = _Keyed[A, B, S](this, dest, true)
    if edge.position != _position then return _path.after(edge, keyed)? end
    if edge.kind isnt _Selected then error end
    _Unpack[A].selected(edge, keyed)?

  fun key(input: A): String => _key(input)
  fun limit(): USize => _max
  fun computation(): StateComputation[A, B, S] => _computation

class val _Split[A: Any val, B: Any val] is _Path[B]
  let _path: _Path[A]
  let _computation: StatelessComputation[A, B]
  let _max: USize
  let _position: USize

  new val create(
    path: _Path[A],
    computation': StatelessComputation[A, B],
    max_outputs: USize)
  =>
    _path = path
    _computation = computation'
    _max = max_outputs
    _position = path.position() + 1

  fun address(): String => _path.address()
  fun service(): U16 => _path.service()
  fun framing(): _Framing ? => _path.framing()?
  fun position(): USize => _position

  fun issue(): (String | None) =>
    match _path.issue()
    | let reason: String => reason
    else
      if _max == 0 then label() + "max_outputs must be positive" end
    end

  fun label(): String =>
    _StageLabel(_position, _computation.name())

  fun describe(coverage: _Coverage): (String | None) =>
    match _path.describe(coverage)
    | let reason: String => return reason
    end
    let stage = _Computed(_computation.name(), _max)
    if not coverage.add[B](_position, stage) then
      _StageLabel(_position, stage.name) + "missing codec"
    end

  fun val bind(dest: _Step[B], distributed: Bool = false): _Head =>
    _path.bind(_Expand[A, B](this, dest), distributed)

  fun val before(edge: _Edge): _Head ? =>
    if edge.position != _position then return _path.before(edge)? end
    if not edge.computed() then error end
    bind(_Pack[B](edge)?, true)

  fun val after(edge: _Edge, dest: _Step[B]): _Head ? =>
    if edge.position != _position then
      return _path.after(edge, _Expand[A, B](this, dest))?
    end
    if not edge.computed() then error end
    _Unpack[B](edge, dest)?

  fun limit(): USize => _max
  fun computation(): StatelessComputation[A, B] => _computation

primitive _StageLabel
  fun apply(position: USize, name: String): String =>
    "stage " + position.string() + " / " + name + " / "
