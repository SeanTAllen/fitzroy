"""
Count each user's payments locally and combine both streams into one total.
"""
use buffered = "buffered"
use f = "fitzroy"

actor Main
  new create(env: Env) =>
    try
      var n = env.args.size()
      let status =
        if (n >= 6) and (env.args(n - 2)? == "status") then
          n = n - 2
          _port(env.args(n + 1)?)?
        end
      let fixed = n == 6
      let units = (n == 5) and (env.args(4)? == "units")
      if (n != 4) and (not fixed) and (not units) then error end
      let sink = _port(env.args(1)?)?
      if sink == 0 then error end
      let role = env.args(2)?
      let port = _port(env.args(3)?)?
      let worker =
        match role
        | "listen" => f.WorkerConfig.listen("totals/1", port)
        | "connect" if port != 0 => f.WorkerConfig.connect("totals/1", port)
        else error
        end
      let output = f.TCPSinkConfig[String](_Text, "127.0.0.1", sink)
      let a: U16 = if fixed then _port(env.args(4)?)? else 0 end
      let b: U16 = if fixed then _port(env.args(5)?)? else 0 end
      let left = _branch("Left", role, a, units)
      let right = _branch("Right", role, b)
      let totals = left.merge[_Update](right).to(_Global(role), 1)
      let app = totals.to_sink(output).with_codec[_Update](_Wire)
      match status
      | let requested: U16 =>
        f.Fitzroy.build_merged_application_with_status(
          env, "Totals", app, requested, worker)
      else f.Fitzroy.build_merged_application(env, "Totals", app, worker)
      end
    else
      env.err.print(
        "usage: local_totals SINK_PORT (listen|connect) PEER_PORT " +
        "[LEFT_PORT RIGHT_PORT | units] [status PORT]")
      env.exitcode(1)
    end

  fun _port(text: String): U16 ? =>
    let port = text.u16()?
    if port.string() != text then error end
    port

  fun _branch(
    name: String,
    role: String,
    port: U16,
    units: Bool = false)
    : f.KeyedPipeline[_Update]
  =>
    let source = f.TCPSourceConfig[String].u32_be(_User, "127.0.0.1", port)
    let input = f.Fitzroy.source[String](name, source)
    let payments =
      if units then input.to(_Units, 10) else input.to(_Positive, 1) end
    payments.local_key_by(_User).to(_Local(role), 26).collect()

primitive _User is f.KeyExtractor[String]
  fun decode(body: Array[U8] val): String ? =>
    if (body.size() != 2) or (body(0)? < 'a') or (body(0)? > 'z') then
      error
    end
    String.from_array(body)

  fun apply(input: String): String => input.substring(0, 1)

primitive _Units is f.StatelessComputation[String, String]
  fun name(): String => "Unit payments"

  fun apply(input: String): Iterator[String] ? =>
    let amount = input(1)?.usize()
    let unit: String val = _User(input) + "\x01"
    Array[String].init(unit, amount).values()

primitive _Positive is f.StatelessComputation[String, String]
  fun name(): String => "Positive payments"

  fun apply(input: String): Iterator[String] ? =>
    let kept = Array[String]
    if input(1)? != 0 then kept.push(input) end
    kept.values()

class _Total
  var amount: U64 = 0

class val _Update
  let source: String
  let user: String
  let increment: U8
  let subtotal: U64

  new val create(role: String, key: String, value: U8, total: U64) =>
    source = role
    user = key
    increment = value
    subtotal = total

class val _Local is f.StateComputation[String, _Update, _Total]
  let _role: String

  new val create(role: String) => _role = role

  fun name(): String => "Local totals"
  fun initial_state(): _Total => _Total

  fun apply(input: String, state: _Total): _Update ? =>
    let amount = input(1)?
    state.amount = state.amount +? amount.u64()
    _Update(_role, _User(input), amount, state.amount)

class val _Global is f.StateComputation[_Update, String, _Total]
  let _role: String

  new val create(role: String) => _role = role

  fun name(): String => "All payments"
  fun initial_state(): _Total => _Total

  fun apply(input: _Update, state: _Total): String ? =>
    state.amount = state.amount +? input.increment.u64()
    let line = recover iso String(64) end
    line.append(input.source)
    line.push(' ')
    line.append(input.user)
    line.push(' ')
    line.append(input.increment.string())
    line.push(' ')
    line.append(input.subtotal.string())
    line.push(' ')
    line.append(_role)
    line.push(' ')
    line.append(state.amount.string())
    line.push('\n')
    consume line

primitive _Wire is f.Codec[_Update]
  fun schema(): String => "payment/1"

  fun encode(input: _Update, writer: buffered.Writer): Array[ByteSeq] val ? =>
    writer.u8(if input.source == "connect" then 0 else 1 end)
    writer.u8(input.user(0)?)
    writer.u8(input.increment)
    writer.u64_be(input.subtotal)
    writer.done()

  fun decode(data: Array[U8] val): _Update ? =>
    if (data.size() != 11) or (data(0)? > 1) then error end
    let source = if data(0)? == 0 then "connect" else "listen" end
    let payment = _User.decode(data.trim(1, 3))?
    let reader = buffered.Reader
    reader.append(data.trim(3))
    _Update(source, _User(payment), payment(1)?, reader.u64_be()?)

primitive _Text
  fun apply(line: String, writer: buffered.Writer): Array[ByteSeq] val =>
    [line]
