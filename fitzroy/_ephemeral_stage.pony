use buffered = "buffered"
use m = "msgpack"

class val _EphemeralStage
  let position: USize
  let name: String
  let keys: USize
  let schema: String
  let trigger: U64
  let post: U64
  let _delay: U64
  let collect: Bool
  let _policy: EphemeralLateDataPolicyValue

  new val create(
    position': USize,
    name': String,
    keys': USize,
    schema': String,
    trigger': U64,
    post': U64,
    delay': U64,
    policy: EphemeralLateDataPolicyValue,
    collect': Bool)
  =>
    collect = collect'
    position = position'
    name = name'
    keys = keys'
    schema = schema'
    trigger = trigger'
    post = post'
    _delay = delay'
    _policy = policy

  fun limit(): USize =>
    ((keys.u128() * 2) + 1).min(USize.max_value().u128()).usize()

  fun describe(out: buffered.Writer) ? =>
    m.MessagePackEncoder.array(out, 9)
    m.MessagePackEncoder.uint(out, if collect then 9 else 8 end)
    m.MessagePackEncoder.uint(out, position.u64())
    _Describe._bin(out, name)?
    m.MessagePackEncoder.uint(out, keys.u64())
    _Describe._bin(out, schema)?
    m.MessagePackEncoder.uint(out, trigger)
    m.MessagePackEncoder.uint(out, post)
    m.MessagePackEncoder.uint(out, _delay)
    match \exhaustive\ _policy
    | _DropLate => m.MessagePackEncoder.uint(out, 0)
    | _FireLate => m.MessagePackEncoder.uint(out, 1)
    end
