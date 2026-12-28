"""
Track each account separately and combine both accounts for each user.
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
      let input =
        f.TCPSourceConfig[_Transaction].u32_be(_Decode, "127.0.0.1", 0)
      let output = f.TCPSinkConfig[String](_Encode, "127.0.0.1", port)
      let transactions = f.Fitzroy.source[_Transaction]("Transactions", input)
      let accounts = transactions.key_by(_Account).to(_Subtotal, 52)
      let users = accounts.key_by(_User).to(_Total, 26)
      f.Fitzroy.build_application(env, "Totals", users.to_sink(output))
    else
      env.err.print("usage: alerts_stateful SINK_PORT")
      env.exitcode(1)
    end

class val _Transaction
  let user: String
  let account: U8
  let amount: U64

  new val create(user': String, account': U8, amount': U64) =>
    user = user'
    account = account'
    amount = amount'

primitive _Decode
  fun decode(body: Array[U8] val): _Transaction ? =>
    if body.size() != 10 then error end
    let user = body(0)?
    let account = body(1)?
    if (user < 'a') or (user > 'z') or (account > 1) then error end
    let raw = body.read_u64(2)?
    _Transaction(
      String.from_array([user]),
      account,
      ifdef littleendian then raw.bswap() else raw end)

class _Balance
  var total: U64 = 0

class val _Update
  let transaction: _Transaction
  let subtotal: U64

  new val create(transaction': _Transaction, subtotal': U64) =>
    transaction = transaction'
    subtotal = subtotal'

primitive _Account is f.KeyExtractor[_Transaction]
  fun apply(input: _Transaction): String =>
    input.user + input.account.string()

primitive _Subtotal is f.StateComputation[_Transaction, _Update, _Balance]
  fun name(): String => "Account"
  fun initial_state(): _Balance => _Balance

  fun apply(input: _Transaction, state: _Balance): _Update ? =>
    state.total = state.total +? input.amount
    _Update(input, state.total)

primitive _User is f.KeyExtractor[_Update]
  fun apply(input: _Update): String => input.transaction.user

primitive _Total is f.StateComputation[_Update, String, _Balance]
  fun name(): String => "User"
  fun initial_state(): _Balance => _Balance

  fun apply(input: _Update, state: _Balance): String ? =>
    let tx = input.transaction
    // The subtotal includes earlier amounts already in the user's total.
    state.total = state.total +? tx.amount
    tx.user + " " + tx.account.string() + " " + input.subtotal.string() +
      " " + state.total.string() + "\n"

primitive _Encode
  fun apply(line: String, writer: buffered.Writer): Array[ByteSeq] val =>
    [line]
