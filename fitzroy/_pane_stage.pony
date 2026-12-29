use buffered = "buffered"
use m = "msgpack"

class val _PaneStage
  let position: USize
  let name: String
  let keys: USize
  let schema: String
  let timing: _WindowTiming
  let collect: Bool
  let _policy: LateDataPolicyValue

  new val create(
    position': USize,
    name': String,
    keys': USize,
    schema': String,
    timing': _WindowTiming,
    policy: LateDataPolicyValue,
    collect': Bool)
  =>
    collect = collect'
    position = position'
    name = name'
    keys = keys'
    schema = schema'
    timing = timing'
    _policy = policy

  fun limit(): USize =>
    // The section holds a header, one entry per key and one per live pane.
    let per_key = timing.slots.u128() + 1
    ((per_key * keys.u128()) + 1).min(USize.max_value().u128()).usize()

  fun describe(out: buffered.Writer) ? =>
    m.MessagePackEncoder.array(out, 9)
    m.MessagePackEncoder.uint(out, if collect then 5 else 3 end)
    m.MessagePackEncoder.uint(out, position.u64())
    _Describe._bin(out, name)?
    m.MessagePackEncoder.uint(out, keys.u64())
    _Describe._bin(out, schema)?
    m.MessagePackEncoder.uint(out, timing.width)
    m.MessagePackEncoder.uint(out, timing.slide)
    m.MessagePackEncoder.uint(out, timing.delay)
    match \exhaustive\ _policy
    | _DropLate => m.MessagePackEncoder.uint(out, 0)
    | _FireLate => m.MessagePackEncoder.uint(out, 1)
    | _PlaceLate => m.MessagePackEncoder.uint(out, 2)
    end
