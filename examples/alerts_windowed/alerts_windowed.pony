"""
Report totals outside -2000 to 2000 for each user. Group transactions
by time, by count or by the lifetime of a short-lived key.
"""
use files = "files"
use buffered = "buffered"
use f = "fitzroy"

actor Main
  new create(env: Env) =>
    try
      let arg = env.args(1)?
      (let argc, let status) = _options(env.args, arg)?
      if (arg == "init") or (arg == "run") then
        _committed(env, arg, argc, status)?
        return
      end
      let port = arg.u16()?
      if (port == 0) or (port.string() != arg) then error end
      let input =
        f.TCPSourceConfig[_Transaction].u32_be(_Decode, "127.0.0.1", 0)
      let output = f.TCPSinkConfig[String](_Encode, "127.0.0.1", port)
      let transactions = f.Fitzroy.source[_Transaction]("Transactions", input)
      let range = f.Fitzroy.range_windows(5_000_000_000)
      if (argc == 5) or (argc == 6) then
        if env.args(2)? != "checkpoint" then error end
        let dir = files.FilePath(files.FileAuth(env.root), env.args(3)?)
        let config = f.MakeCheckpointConfig(dir, "v1", 2) as f.CheckpointConfig
        let id = env.args(4)?
        let replay =
          f.ReplaySourceConfig[_Transaction](_Decode, "127.0.0.1", 0, id)
        let src = f.Fitzroy.replay_source[_Transaction]("Transactions", replay)
        let mode = if argc == 5 then "sliding" else env.args(5)? end
        if (argc == 6) and (mode == "sliding") then error end
        let groups = _groups(mode)?
        let app =
          src.key_by(_User).to_window(groups, 26, _Totals).to_sink(output)
        match status
        | let service: U16 =>
          f.Fitzroy.build_recoverable_application_with_status(
            env, "Alerts", app, config, service)
        else f.Fitzroy.build_recoverable_application(env, "Alerts", app, config)
        end
        return
      end
      if argc > 3 then error end
      let windows: f.Windows[_Transaction, String, _Total] =
        if argc == 2 then
          range.over(_Sum)
        else
          match env.args(2)?
          | "count" => f.Fitzroy.count_windows(4).over(_Sum)
          | "sliding" => _SlidingAlerts()
          | "ephemeral" => _EphemeralAlerts()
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
      let app = alerts.to_sink(output)
      match status
      | let service: U16 =>
        f.Fitzroy.build_application_with_status(env, "Alerts", app, service)
      else f.Fitzroy.build_application(env, "Alerts", app)
      end
    else
      env.err.print(
        "usage: alerts_windowed SINK_PORT " +
            "[count|fire|oldest|ephemeral|sliding|" +
            "checkpoint DIR STREAM_ID [count|tumbling|ephemeral]] " +
            "[status PORT]\n" +
            "       alerts_windowed init DIR STREAM_ID MODE RECEIVER_ID\n" +
            "       alerts_windowed run DIR STREAM_ID MODE RECEIVER_ID " +
            "LINEAGE RECEIVER_PORT [EVERY_FRAMES] [status PORT]")
      env.exitcode(1)
    end

  fun _options(args: Array[String] val, arg: String)
    : (USize, (U16 | None)) ?
  =>
    let n = args.size()
    // A checkpoint directory or stream ID can also be named "status".
    let suffix =
      if arg == "init" then false
      elseif arg == "run" then (n == 10) or (n == 11)
      elseif (n > 2) and (args(2)? == "checkpoint") then (n == 7) or (n == 8)
      else (n == 4) or (n == 5)
      end
    if suffix and (args(n - 2)? == "status") then
      let text = args(n - 1)?
      let port = text.u16(10)?
      if port.string() != text then error end
      (n - 2, port)
    else (n, None)
    end

  fun _groups(mode: String): f.Windows[_Transaction, String, _Total] ? =>
    match mode
    | "sliding" => _SlidingAlerts()
    | "tumbling" =>
      f.Fitzroy.range_windows(5_000_000_000).aligned().over(_Sum.with_end())
    | "count" => f.Fitzroy.count_windows(4).over(_Sum)
    | "ephemeral" => _EphemeralAlerts()
    else error
    end

  fun _committed(
    env: Env,
    verb: String,
    argc: USize,
    status: (U16 | None))
    ?
  =>
    let args = env.args
    match (verb, argc)
    | ("init", 6) | ("run", 8) | ("run", 9) => None
    else error
    end
    let path = args(2)?
    if (path.size() == 0) or path.contains("\x00") then error end
    for part in path.split("/").values() do
      if part == ".." then error end
    end
    let dir = files.FilePath(files.FileAuth(env.root), path)
    let input =
      f.ReplaySourceConfig[_Transaction](_Decode, "127.0.0.1", 0, args(3)?)
    let src = f.Fitzroy.replay_source[_Transaction]("Transactions", input)
    let alerts = src.key_by(_User).to_window(_groups(args(4)?)?, 26, _Totals)
    let app = f.Fitzroy.to_committed_sink[String](alerts, _Encode, args(5)?)
    if verb == "init" then
      f.Fitzroy.init_committed_application(env, "Alerts", app, dir, "v1")
    else
      let port = args(7)?.u16()?
      if (port == 0) or (port.string() != args(7)?) then error end
      let every: U64 =
        if argc == 9 then
          let value = args(8)?.u64(10)?
          if value.string() != args(8)? then error end
          value
        else 2
        end
      let conf = f.MakeCheckpointConfig(dir, "v1", every) as f.CheckpointConfig
      match status
      | let service: U16 =>
        f.Fitzroy.build_committed_application_with_status(
          env, "Alerts", app, conf, args(6)?, port, service)
      else
        f.Fitzroy.build_committed_application(
          env, "Alerts", app, conf, args(6)?, port)
      end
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

  new val with_end() => _show_end = true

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

primitive _Encode is f.Codec[String]
  fun schema(): String => "alert/text/1"

  fun encode(line: String, writer: buffered.Writer): Array[ByteSeq] val =>
    [line]

  fun decode(bytes: Array[U8] val): String => String.from_array(bytes)

  fun apply(line: String, writer: buffered.Writer): Array[ByteSeq] val =>
    [line]

primitive _EphemeralAlerts
  fun apply(): f.EphemeralWindows[_Transaction, String, _Total] =>
    f.Fitzroy.ephemeral_windows(5_000_000_000, 2_000_000_000)
      .with_late_data_policy(f.LateDataPolicy.fire_per_message()).over(_Sum)

primitive _SlidingAlerts
  fun apply(): f.RangeWindows[_Transaction, String, _Total] =>
    f.Fitzroy.range_windows(5_000_000_000).with_slide(2_000_000_000)
      .with_delay(2_000_000_000).aligned().over(_Sum.with_end())

primitive _Totals is f.StateCodec[_Total]
  fun schema(): String => "total/f64/1"

  fun encode(state: _Total box, writer: buffered.Writer): Array[ByteSeq] val =>
    writer.u64_be(state.amount.bits())
    writer.done()

  fun decode(data: Array[U8] val): _Total ? =>
    if data.size() != 8 then error end
    let raw = data.read_u64(0)?
    let total = _Total
    total.amount =
      F64.from_bits(ifdef littleendian then raw.bswap() else raw end)
    total
