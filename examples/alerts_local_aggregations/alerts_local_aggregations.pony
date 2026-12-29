"""
Send one update per pair of transactions. Group by user by default.
"""
use buffered = "buffered"
use f = "fitzroy"

actor Main
  new create(env: Env) =>
    try
      let port = _port(env.args(1)?)?
      if port == 0 then error end
      let all = (env.args.size() > 2) and (env.args(2)? == "all")
      let role: USize = if all then 3 else 2 end
      let worker =
        match env.args.size() - role
        | 0 => None
        | 2 =>
          let peer = _port(env.args(role + 1)?)?
          match env.args(role)?
          | "listen" => f.WorkerConfig.listen("pairs/1", peer)
          | "connect" if peer != 0 => f.WorkerConfig.connect("pairs/1", peer)
          else error
          end
        else error
        end
      let input = f.TCPSourceConfig[String].u32_be(_User, "127.0.0.1", 0)
      let output = f.TCPSinkConfig[String](_Encode, "127.0.0.1", port)
      let payments = f.Fitzroy.source[String]("Input", input)
      let totals =
        if all then
          let pairs = payments.local_collect().to(_Pair, 1).to(_Complete, 1)
          pairs.collect().to(_Count, 1)
        else
          let pairs =
            payments.local_key_by(_User).to(_Pair, 26).to(_Complete, 1)
          pairs.key_by(_User).to(_Count, 26)
        end
      f.Fitzroy.build_application(
        env, "Pairs", totals.to_sink(output), worker)
    else
      env.err.print(
        "usage: alerts_local_aggregations SINK_PORT [all] " +
          "[listen|connect PORT]")
      env.exitcode(1)
    end

  fun _port(arg: String): U16 ? =>
    let port = arg.u16()?
    if port.string() != arg then error end
    port

primitive _User is f.KeyExtractor[String]
  fun decode(body: Array[U8] val): String ? =>
    if body.size() != 1 then error end
    let user = body(0)?
    if (user < 'a') or (user > 'z') then error end
    String.from_array(body)

  fun apply(user: String): String => user

class _Pending
  var odd: Bool = false

primitive _Pair is f.StateComputation[String, String, _Pending]
  fun name(): String => "Pair"
  fun initial_state(): _Pending => _Pending

  fun apply(user: String, state: _Pending): String =>
    state.odd = not state.odd
    if state.odd then "" else user end

primitive _Complete is f.StatelessComputation[String, String]
  fun name(): String => "Complete pairs"

  fun apply(user: String): Iterator[String] =>
    let updates = Array[String]
    if user.size() > 0 then updates.push(user) end
    updates.values()

class _Total
  var count: U64 = 0

primitive _Count is f.StateComputation[String, String, _Total]
  fun name(): String => "Count"
  fun initial_state(): _Total => _Total

  fun apply(user: String, state: _Total): String ? =>
    state.count = state.count +? 2
    user + " " + state.count.string() + "\n"

primitive _Encode
  fun apply(line: String, writer: buffered.Writer): Array[ByteSeq] val =>
    [line]
