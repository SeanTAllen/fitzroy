"""
Add votes for each lowercase ASCII letter. Send the new total after each vote.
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
      let input = f.TCPSourceConfig[Votes].u32_be(_Decode, "127.0.0.1", 0)
      let output = f.TCPSinkConfig[LetterTotal](_Encode, "127.0.0.1", port)
      let votes = f.Fitzroy.source[Votes]("Input", input)
      let totals = votes.key_by(ByLetter).to(AddVotes where max_keys = 26)
      f.Fitzroy.build_application(env, "Alphabet", totals.to_sink(output))
    else
      env.err.print("usage: alphabet SINK_PORT")
      env.exitcode(1)
    end

class val Votes
  """
  An increment for one letter.
  """
  let letter: U8
  let count: U32

  new val create(letter': U8, count': U32) =>
    letter = letter'
    count = count'

class val LetterTotal
  """
  The total for a letter after the latest increment.
  """
  let letter: U8
  let count: U64

  new val create(letter': U8, count': U64) =>
    letter = letter'
    count = count'

class LetterState
  """
  Each letter starts with zero votes.
  """
  var count: U64 = 0

primitive ByLetter is f.KeyExtractor[Votes]
  """
  Use the letter as a one-byte key.
  """
  fun apply(input: Votes): String =>
    let i = (input.letter - 'a').usize()
    "abcdefghijklmnopqrstuvwxyz".trim(i, i + 1)

primitive AddVotes is f.StateComputation[Votes, LetterTotal, LetterState]
  """
  Stop the application if the total exceeds the range of U64.
  """
  fun name(): String => "Add votes"
  fun initial_state(): LetterState => LetterState

  fun apply(input: Votes, state: LetterState): LetterTotal ? =>
    state.count = state.count +? input.count.u64()
    LetterTotal(input.letter, state.count)

primitive _Decode
  fun decode(body: Array[U8] val): Votes ? =>
    if body.size() != 5 then error end
    let letter = body(0)?
    if (letter < 'a') or (letter > 'z') then error end
    let raw = body.read_u32(1)?
    Votes(letter, ifdef littleendian then raw.bswap() else raw end)

primitive _Encode
  fun apply(total: LetterTotal, writer: buffered.Writer): Array[ByteSeq] val =>
    writer .> u32_be(9) .> u8(total.letter) .> u64_be(total.count).done()
