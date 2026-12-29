use buffered = "buffered"
use p = "collections/persistent"

type _Registrations is p.Vec[_Registration]

interface val _Registration
  fun schema(): String
  fun same_type(other: _Registration): Bool

// A nominal match on _Registered[A] would distinguish equivalent unions
// whose members appear in a different order.
interface val _CodecFor[A: Any val]
  fun codec(): Codec[A]

class val _Registered[A: Any val] is (_Registration & _CodecFor[A])
  let _codec: Codec[A]

  new val create(codec': Codec[A]) => _codec = codec'

  fun schema(): String => _codec.schema()
  fun codec(): Codec[A] => _codec

  fun same_type(other: _Registration): Bool =>
    match other
    | let known: _CodecFor[A] => true
    else false
    end

primitive _StringCodec is Codec[String]
  fun schema(): String => "fitzroy/string/1"

  fun encode(input: String, writer: buffered.Writer): Array[ByteSeq] val =>
    [input]

  fun decode(data: Array[U8] val): String => String.from_array(data)

primitive _BytesCodec is Codec[Array[U8] val]
  fun schema(): String => "fitzroy/bytes/1"

  fun encode(input: Array[U8] val, writer: buffered.Writer)
    : Array[ByteSeq] val
  =>
    [input]

  fun decode(data: Array[U8] val): Array[U8] val => data

primitive _Body
primitive _Decoded
primitive _Selected
primitive _Encoded
type _Kind is (_Body | _Decoded | _Selected | _Computed | _Encoded)

primitive _Global

primitive _WorkerLocal
  fun unsupported[A: Any val](key: KeyExtractor[A]): String =>
    if key is _CollectKey[A] then "local_collect requires a plain TCP source"
    else "local_key_by requires a plain TCP source"
    end

type _Scope is (_Global | _WorkerLocal)

class val _Computed
  let name: String
  let limit: USize
  let scope: (_Scope | None)
  let collect: Bool

  new val create(
    name': String,
    limit': USize,
    scope': (_Scope | None) = None,
    collect': Bool = false)
  =>
    scope = scope'
    collect = collect'
    name = name'
    limit = limit'

class val _Edge
  let position: USize
  let kind: _Kind
  let schema: String
  let _entry: _Registration

  new val create(
    position': USize,
    kind': _Kind,
    schema': String,
    entry: _Registration)
  =>
    position = position'
    kind = kind'
    schema = schema'
    _entry = entry

  fun computed(): Bool =>
    match kind
    | let stage: _Computed => true
    else false
    end

  fun label(): String =>
    match \exhaustive\ kind
    | _Body => "frame body"
    | _Decoded => "decoded input"
    | _Selected => "stage " + position.string() + " key"
    | let stage: _Computed => "stage " + position.string() + " result"
    | _Encoded => "encoded output"
    end

  fun codec[A: Any val](): Codec[A] ? =>
    match _entry
    | let known: _CodecFor[A] => known.codec()
    else error
    end

class _Coverage
  embed _entries: Array[(_Registration, String)] =
    Array[(_Registration, String)]
  let edges: Array[_Edge] = Array[_Edge]

  new create() =>
    _entries.push((_Registered[String](_StringCodec), _StringCodec.schema()))
    let bytes = _Registered[Array[U8] val](_BytesCodec)
    _entries.push((bytes, bytes.schema()))

  fun ref check(codecs: _Registrations): (String | None) =>
    for (i, entry) in codecs.pairs() do
      let schema = entry.schema()
      if schema.size() == 0 then
        return "empty codec schema / registration " + (i + 1).string()
      end
      for (other, id) in _entries.values() do
        if entry.same_type(other) then
          return "duplicate codec for type / " + id + " / " + schema
        end
        if schema == id then return "duplicate codec schema / " + id end
      end
      _entries.push((entry, schema))
    end

  fun ref raw(kind: (_Body | _Encoded)) =>
    if not add[Array[U8] val](0, kind) then _Unreachable() end

  fun ref add[A: Any val](position: USize, kind: _Kind): Bool =>
    for (entry, schema) in _entries.values() do
      match entry
      | let known: _CodecFor[A] =>
        edges.push(_Edge(position, kind, schema, entry))
        return true
      end
    end
    false
