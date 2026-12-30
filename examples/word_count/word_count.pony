"""
Count occurrences of each word and emit the updated total in stream order.
"""
use buffered = "buffered"
use f = "fitzroy"
use files = "files"

class val _PlainMode
  let port: U16
  let worker: (f.WorkerConfig | None)
  let status: (U16 | None)

  new val create(
    port': U16,
    worker': (f.WorkerConfig | None),
    status': (U16 | None))
  =>
    status = status'
    port = port'
    worker = worker'

class val _RecoverableMode
  let port: U16
  let checkpoint: f.CheckpointConfig
  let stream_id: String
  let peer: (f.PeerConfig | None)
  let status: (U16 | None)

  new val create(
    port': U16,
    checkpoint': f.CheckpointConfig,
    stream_id': String,
    peer': (f.PeerConfig | None),
    status': (U16 | None))
  =>
    port = port'
    checkpoint = checkpoint'
    stream_id = stream_id'
    peer = peer'
    status = status'

class val _VerifyMode
  let checkpoint: f.CheckpointConfig
  let stream_id: String

  new val create(checkpoint': f.CheckpointConfig, stream_id': String) =>
    checkpoint = checkpoint'
    stream_id = stream_id'

class val _ArchiveMode
  let root: files.FilePath
  let incoming: String
  let stream_id: String

  new val create(
    root': files.FilePath,
    incoming': String,
    stream_id': String)
  =>
    root = root'
    incoming = incoming'
    stream_id = stream_id'

type _RunMode is (_PlainMode | _RecoverableMode | _VerifyMode | _ArchiveMode)

actor Main
  new create(env: Env) =>
    match \exhaustive\ _parse(env)
    | let mode: _PlainMode =>
      let input = f.TCPSourceConfig[String].u32_be(_Decode, "127.0.0.1", 0)
      let output = f.TCPSinkConfig[WordTotal](_Encode, "127.0.0.1", mode.port)
      let app =
        _build[f.Plain](f.Fitzroy.source[String]("Input", input), output)
      match mode.status
      | let port: U16 =>
        f.Fitzroy.build_application_with_status(
          env, "Word Count", app, port, mode.worker)
      else f.Fitzroy.build_application(env, "Word Count", app, mode.worker)
      end
    | let mode: _RecoverableMode =>
      let app = _replay(mode.stream_id, mode.port)
      match \exhaustive\ mode.status
      | let port: U16 =>
        f.Fitzroy.build_recoverable_application_with_status(
          env, "Word Count", app, mode.checkpoint, port, mode.peer)
      | None =>
        f.Fitzroy.build_recoverable_application(
          env, "Word Count", app, mode.checkpoint, mode.peer)
      end
    | let mode: _ArchiveMode =>
      f.Fitzroy.archive_checkpoint(
        env,
        "Word Count",
        _replay(mode.stream_id, 1),
        mode.root,
        _revision(),
        mode.incoming)
    | let mode: _VerifyMode =>
      // Verification builds the same pipeline but never uses the sink port.
      f.Fitzroy.verify_checkpoint(
        env, "Word Count", _replay(mode.stream_id, 1), mode.checkpoint)
    | None =>
      env.err.print(
        "usage: word_count SINK_PORT " +
          "[[listen|connect PORT] [status PORT] | checkpoint DIR " +
          "EVERY_FRAMES STREAM_ID [listen|connect PORT] [status PORT]]\n" +
          "       word_count verify DIR STREAM_ID\n" +
          "       word_count archive ARCHIVE LEAF STREAM_ID")
      env.exitcode(1)
    end

  fun _revision(): String => "word-count/1"

  fun _replay(stream_id: String, port: U16): f.Application[f.Replayable] =>
    let input = f.ReplaySourceConfig[String](_Decode, "127.0.0.1", 0, stream_id)
    let output = f.TCPSinkConfig[WordTotal](_Encode, "127.0.0.1", port)
    _build[f.Replayable](
      f.Fitzroy.replay_source[String]("Input", input), output)

  fun _checkpoint(
    env: Env,
    path: String,
    every: U64)
    : f.CheckpointConfig ?
  =>
    if path.size() == 0 then error end
    let dir = files.FilePath(files.FileAuth(env.root), path)
    f.MakeCheckpointConfig(dir, _revision(), every) as f.CheckpointConfig

  fun _parse(env: Env): (_RunMode | None) =>
    try
      let arg = env.args(1)?
      if arg == "archive" then
        if env.args.size() != 5 then error end
        let path = env.args(2)?
        let leaf = env.args(3)?
        let stream = env.args(4)?
        if (path.size() == 0) or (leaf.size() == 0) or (stream.size() == 0)
        then
          error
        end
        for part in path.split("/").values() do
          if part == ".." then error end
        end
        let root = files.FilePath(files.FileAuth(env.root), path)
        return _ArchiveMode(root, leaf, stream)
      end
      if arg == "verify" then
        if env.args.size() != 4 then error end
        let stream = env.args(3)?
        if stream.size() == 0 then error end
        return _VerifyMode(_checkpoint(env, env.args(2)?, 1)?, stream)
      end
      let port = _port(arg)?
      if port == 0 then error end
      var argc = env.args.size()
      let status =
        if ((argc == 4) or (argc == 6) or (argc == 8) or (argc == 10)) and
          (env.args(argc - 2)? == "status") and
          ((argc >= 8) or (env.args(2)? != "checkpoint"))
        then
          argc = argc - 2
          _port(env.args(argc + 1)?)?
        end
      match argc
      | 2 => _PlainMode(port, None, status)
      | 4 =>
        let number = _port(env.args(3)?)?
        let worker =
          match env.args(2)?
          | "listen" => f.WorkerConfig.listen(_revision(), number)
          | "connect" if number != 0 =>
            f.WorkerConfig.connect(_revision(), number)
          else error
          end
        _PlainMode(port, worker, status)
      | 6 | 8 =>
        if env.args(2)? != "checkpoint" then error end
        let dir_arg = env.args(3)?
        let every_arg = env.args(4)?
        let every = every_arg.u64()?
        if (every == 0) or (every.string() != every_arg) then error end
        let stream_id = env.args(5)?
        if stream_id.size() == 0 then error end
        let checkpoint = _checkpoint(env, dir_arg, every)?
        let peer = if argc == 8 then _peer(env.args)? end
        _RecoverableMode(port, checkpoint, stream_id, peer, status)
      else error
      end
    else
      None
    end

  fun _port(text: String): U16 ? =>
    let port = text.u16()?
    if port.string() != text then error end
    port

  fun _peer(args: Array[String] val): f.PeerConfig ? =>
    let port = _port(args(7)?)?
    match args(6)?
    | "listen" => f.MakePeerConfig.listen(port)
    | "connect" =>
      match \exhaustive\ f.MakePeerConfig.connect(port)
      | let peer: f.PeerConfig => peer
      | f.ZeroPeerPort => error
      end
    else error
    end

  fun _build[R: f.SourceMode](
    lines: f.Pipeline[String, R],
    output: f.TCPSinkConfig[WordTotal])
    : f.Application[R]
  =>
    // A 1 MiB body holds up to 524,288 one-byte words with separators.
    let words = lines.to(Split where max_outputs = 524_288)
    let totals =
      words.key_by(_ByWord).to(
        AddCount where max_keys = 1_000_000, state_codec = WordCounts)
    totals.to_sink(output).with_codec(WordTotalWire)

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
