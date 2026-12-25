"""
Count occurrences of each word and emit the updated total in stream order.
"""
use buffered = "buffered"
use f = "fitzroy"

actor Main
  new create(env: Env) =>
    try
      let worker =
        match env.args.size()
        | 2 => None
        | 4 =>
          let peer = env.args(3)?
          let number = peer.u16()?
          if number.string() != peer then error end
          let revision = "word-count/1"
          match env.args(2)?
          | "listen" => f.WorkerConfig.listen(revision, number)
          | "connect" if number != 0 => f.WorkerConfig.connect(revision, number)
          else error
          end
        else error
        end
      let arg = env.args(1)?
      let port = arg.u16()?
      if (port == 0) or (port.string() != arg) then error end
      let input = f.TCPSourceConfig[String].u32_be(_Decode, "127.0.0.1", 0)
      let output = f.TCPSinkConfig[WordTotal](_Encode, "127.0.0.1", port)
      let lines = f.Fitzroy.source[String]("Input", input)
      // A 1 MiB body holds up to 524,288 one-byte words with separators.
      let words = lines.to(Split where max_outputs = 524_288)
      let totals =
        words.key_by(_ByWord).to(
          AddCount where max_keys = 1_000_000, state_codec = WordCounts)
      let app = totals.to_sink(output).with_codec(WordTotalWire)
      f.Fitzroy.build_application(env, "Word Count", app, worker)
    else
      env.err.print("usage: word_count SINK_PORT [listen|connect PORT]")
      env.exitcode(1)
    end

primitive _Decode
  fun decode(body: Array[U8] val): String => String.from_array(body)

primitive Split is f.StatelessComputation[String, String]
  """
  Split the input at ASCII punctuation and whitespace. Skip empty words.
  """
  fun name(): String => "Split (256 bytes per word)"
  fun apply(input: String): Iterator[String] => _Words(input)

class _Words is Iterator[String]
  let _input: String
  var _offset: USize = 0

  new create(input: String) => _input = input

  fun ref has_next(): Bool =>
    try
      while _separator(_input(_offset)?) do _offset = _offset + 1 end
      true
    else
      false
    end

  fun ref next(): String ? =>
    if not has_next() then error end
    let start = _offset
    while _offset < _input.size() do
      if _separator(_input(_offset)?) then break end
      if (_offset - start) == 256 then error end
      _offset = _offset + 1
    end
    // A shared slice could keep a whole frame alive for a single key.
    let word = _input.substring(start.isize(), _offset.isize())
    word.lower_in_place()
    consume word

  fun _separator(b: U8): Bool =>
    ((b >= 9) and (b <= 13)) or
      ((b >= 32) and (b <= 47)) or
      ((b >= 58) and (b <= 64)) or
      ((b >= 91) and (b <= 96)) or
      ((b >= 123) and (b <= 126))

primitive _ByWord
  fun apply(word: String): String => word

class WordState
  """
  The number of occurrences of one word.
  """
  var count: U64 = 0

class val WordTotal
  """
  A word and its updated count.
  """
  let word: String
  let count: U64

  new val create(word': String, count': U64) =>
    word = word'
    count = count'

primitive AddCount is f.StateComputation[String, WordTotal, WordState]
  """
  Count this occurrence. Stop the run on overflow.
  """
  fun name(): String => "Count"
  fun initial_state(): WordState => WordState

  fun apply(input: String, state: WordState): WordTotal ? =>
    state.count = state.count +? 1
    WordTotal(input, state.count)

primitive WordCounts is f.StateCodec[WordState]
  """
  Encode each word counter as an eight-byte big-endian unsigned integer.
  """
  fun schema(): String =>
    """
    Identify the first version of the word state format.
    """
    "word-state/1"

  fun encode(state: WordState box, writer: buffered.Writer)
    : Array[ByteSeq] val
  =>
    """
    Return the current count as eight big-endian bytes.
    """
    writer .> u64_be(state.count).done()

  fun decode(data: Array[U8] val): WordState ? =>
    """
    Read an eight-byte count into a fresh counter.
    """
    if data.size() != 8 then error end
    let raw = data.read_u64(0)?
    let state = WordState
    state.count = ifdef littleendian then raw.bswap() else raw end
    state

primitive WordTotalWire is f.Codec[WordTotal]
  """
  Keep the word bytes separate from the eight-byte big-endian count.
  """
  fun schema(): String =>
    """
    Identify the first version of the word total format.
    """
    "word-total/1"

  fun encode(input: WordTotal, writer: buffered.Writer): Array[ByteSeq] val =>
    """
    Return the count followed by the original word buffer.
    """
    writer.u64_be(input.count)
    let buffers = writer.done()
    buffers.push(input.word)
    consume buffers

  fun decode(data: Array[U8] val): WordTotal ? =>
    """
    Read an eight-byte count and use all remaining bytes as the word.
    """
    let raw = data.read_u64(0)?
    let count = ifdef littleendian then raw.bswap() else raw end
    WordTotal(String.from_array(data.trim(8)), count)

primitive _Encode
  fun apply(total: WordTotal, writer: buffered.Writer): Array[ByteSeq] val =>
    [total.word; ", "; total.count.string(); "\n"]
