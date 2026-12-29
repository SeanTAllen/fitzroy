"""
Report totals outside -2000 to 2000 for each user. Group transactions
by time, by count or by the lifetime of a short-lived key.
"""
use buffered = "buffered"
use f = "fitzroy"

actor Main
  new create(env: Env) =>
    try
      if (env.args.size() < 2) or (env.args.size() > 3) then error end
      let arg = env.args(1)?
      let port = arg.u16()?
      if (port == 0) or (port.string() != arg) then error end
      let input =
        f.TCPSourceConfig[_Transaction].u32_be(_Decode, "127.0.0.1", 0)
      let output = f.TCPSinkConfig[String](_Encode, "127.0.0.1", port)
      let transactions = f.Fitzroy.source[_Transaction]("Transactions", input)
      let range = f.Fitzroy.range_windows(5_000_000_000)
      let windows: f.Windows[_Transaction, String, _Total] =
        if env.args.size() == 2 then
          range.over(_Sum)
        else
          match env.args(2)?
          | "count" => f.Fitzroy.count_windows(4).over(_Sum)
          | "sliding" =>
            range.with_slide(2_000_000_000).with_delay(2_000_000_000)
              .aligned().over(_Sum.sliding())
          | "ephemeral" =>
            let policy = f.LateDataPolicy.fire_per_message()
            f.Fitzroy.ephemeral_windows(5_000_000_000, 2_000_000_000)
              .with_late_data_policy(policy).over(_Sum)
          | "fire" =>
            range.with_late_data_policy(f.LateDataPolicy.fire_per_message())
              .over(_Sum)
          | "oldest" =>
            let policy = f.LateDataPolicy.place_in_oldest_window()
            range.with_late_data_policy(policy).over(_Sum)
          else error
          end
        end
      let alerts = transactions.key_by(_User).to_window(windows, 26)
      f.Fitzroy.build_application(env, "Alerts", alerts.to_sink(output))
    else
      env.err.print(
        "usage: alerts_windowed SINK_PORT " +
            "[count|fire|oldest|ephemeral|sliding]")
      env.exitcode(1)
    end

class val _Transaction
  let user: String
  let timestamp: U64
  let amount: F64

  new val create(user': String, timestamp': U64, amount': F64) =>
    user = user'
    timestamp = timestamp'
    amount = amount'

primitive _Decode is f.EventTime[_Transaction]
  fun decode(body: Array[U8] val): _Transaction ? =>
    if body.size() != 17 then error end
    let user = body(0)?
    if (user < 'a') or (user > 'z') then error end
    let amount = F64.from_bits(_read(body, 9)?)
    if not amount.finite() then error end
    _Transaction(String.from_array([user]), _read(body, 1)?, amount)

  fun _read(body: Array[U8] val, offset: USize): U64 ? =>
    let raw = body.read_u64(offset)?
    ifdef littleendian then raw.bswap() else raw end

  fun event_time_ns(input: _Transaction): U64 => input.timestamp

primitive _User is f.KeyExtractor[_Transaction]
  fun apply(input: _Transaction): String => input.user

class _Total
  var amount: F64 = 0

class val _Sum is f.Aggregation[_Transaction, String, _Total]
  let _show_end: Bool

  new val create() => _show_end = false

  new val sliding() => _show_end = true

  fun name(): String => "Total"

  fun initial_accumulator(): _Total => _Total

  fun update(input: _Transaction, acc: _Total) =>
    acc.amount = acc.amount + input.amount

  fun combine(left: _Total box, right: _Total box): _Total =>
    let total = _Total
    total.amount = left.amount + right.amount
    total

  fun output(key: String, last: U64, acc: _Total box): (String | None) =>
    let kind =
      if acc.amount > 2000 then "DepositAlert"
      elseif acc.amount < -2000 then "WithdrawalAlert"
      else return None
      end
    let end_time = if _show_end then " ending " + last.string() else "" end
    kind + " for " + key + ": " + acc.amount.string() + end_time + "\n"

primitive _Encode
  fun apply(line: String, writer: buffered.Writer): Array[ByteSeq] val =>
    [line]
