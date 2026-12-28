"""
Send one alert for each amount outside the inclusive range -1000 to 1000.
"""
use buffered = "buffered"
use f = "fitzroy"

actor Main
  new create(env: Env) =>
    try
      if env.args.size() != 2 then error end
      let arg = env.args(1)?
      let port = arg.u16()?
      if (port == 0) or (port.string() != arg) then error end
      let input = f.TCPSourceConfig[F64].u32_be(_Amount, "127.0.0.1", 0)
      let output = f.TCPSinkConfig[String](_Encode, "127.0.0.1", port)
      let amounts = f.Fitzroy.source[F64]("Transactions", input)
      let alerts = amounts.to[String](_CheckTransaction, 1)
      f.Fitzroy.build_application(env, "Alerts", alerts.to_sink(output))
    else
      env.err.print("usage: alerts_stateless SINK_PORT")
      env.exitcode(1)
    end

primitive _Amount
  fun decode(body: Array[U8] val): F64 ? =>
    if body.size() != 8 then error end
    let raw = body.read_u64(0)?
    let amount = F64.from_bits(ifdef littleendian then raw.bswap() else raw end)
    if not amount.finite() then error end
    amount

primitive _CheckTransaction is f.StatelessComputation[F64, String]
  fun name(): String => "Check Transaction"

  fun apply(amount: F64): Iterator[String] =>
    let alerts = Array[String]
    if amount > 1000 then
      alerts.push("DepositAlert: " + amount.string() + "\n")
    elseif amount < -1000 then
      alerts.push("WithdrawalAlert: " + amount.string() + "\n")
    end
    alerts.values()

primitive _Encode
  fun apply(line: String, writer: buffered.Writer): Array[ByteSeq] val =>
    [line]
