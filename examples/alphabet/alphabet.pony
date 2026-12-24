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
      let input = f.TCPSourceConfig[Votes].u32_be(VotesWire, "127.0.0.1", 0)
      let output = f.TCPSinkConfig[LetterTotal](_Encode, "127.0.0.1", port)
      let votes = f.Fitzroy.source[Votes]("Input", input)
      let totals = votes.key_by(ByLetter).to(AddVotes where max_keys = 26)
      let app = totals.to_sink(output)
        .with_codec[Votes](VotesWire)
        .with_codec[LetterTotal](LetterTotalWire)
      f.Fitzroy.build_application(env, "Alphabet", app)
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

primitive VotesWire is f.Codec[Votes]
  """
  Use the TCP input frame body format. A lowercase ASCII letter
  precedes a four-byte big-endian count.
  """
  fun schema(): String =>
    """
    Identify the first version of the vote format.
    """
    "votes/1"

  fun encode(input: Votes, writer: buffered.Writer): Array[ByteSeq] val ? =>
    """
    Reject any letter outside the lowercase ASCII range.
    """
    _CheckLetter(input.letter)?
    writer .> u8(input.letter) .> u32_be(input.count).done()

  fun decode(body: Array[U8] val): Votes ? =>
    """
    Read a lowercase ASCII letter and a four-byte count.
    """
    if body.size() != 5 then error end
    let letter = body(0)?
    _CheckLetter(letter)?
    let raw = body.read_u32(1)?
    Votes(letter, ifdef littleendian then raw.bswap() else raw end)

primitive LetterTotalWire is f.Codec[LetterTotal]
  """
  Encode one letter and an eight-byte big-endian count.
  """
  fun schema(): String =>
    """
    Identify the first version of the total format.
    """
    "letter-total/1"

  fun encode(input: LetterTotal, writer: buffered.Writer)
    : Array[ByteSeq] val ?
  =>
    """
    Reject any letter outside the lowercase ASCII range.
    """
    _CheckLetter(input.letter)?
    writer .> u8(input.letter) .> u64_be(input.count).done()

  fun decode(body: Array[U8] val): LetterTotal ? =>
    """
    Read a lowercase ASCII letter and an eight-byte count.
    """
    if body.size() != 9 then error end
    let letter = body(0)?
    _CheckLetter(letter)?
    let raw = body.read_u64(1)?
    LetterTotal(letter, ifdef littleendian then raw.bswap() else raw end)

primitive _CheckLetter
  fun apply(letter: U8) ? =>
    if (letter < 'a') or (letter > 'z') then error end

primitive _Encode
  fun apply(total: LetterTotal, writer: buffered.Writer): Array[ByteSeq] val =>
    writer .> u32_be(9) .> u8(total.letter) .> u64_be(total.count).done()
