use buffered = "buffered"
use m = "msgpack"

class val _GroupStage
  let position: USize
  let name: String
  let keys: USize
  let schema: String
  let count: USize
  let collect: Bool

  new val create(
    position': USize,
    name': String,
    keys': USize,
    schema': String,
    count': USize,
    collect': Bool)
  =>
    collect = collect'
    position = position'
    name = name'
    keys = keys'
    schema = schema'
    count = count'

  fun limit(): USize =>
    // Keep the count separate so the codec can use the full record size.
    ((keys.u128() * 2) + 1).min(USize.max_value().u128()).usize()

  fun describe(out: buffered.Writer) ? =>
    m.MessagePackEncoder.array(out, 6)
    m.MessagePackEncoder.uint(out, if collect then 7 else 6 end)
    m.MessagePackEncoder.uint(out, position.u64())
    _Describe._bin(out, name)?
    m.MessagePackEncoder.uint(out, keys.u64())
    _Describe._bin(out, schema)?
    m.MessagePackEncoder.uint(out, count.u64())
