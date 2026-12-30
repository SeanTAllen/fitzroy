"""
Exercise typed framing through an independent application.
"""
use buffered = "buffered"
use f = "fitzroy"
use files = "files"

actor \nodoc\ Main
  new create(env: Env) =>
    try
      let arg = env.args(1)?
      if ((arg == "replay-no-codec") or (arg == "coord-no-codec") or
        (arg == "verify-no-codec")) and
        (env.args.size() == 4)
      then
        _replay_no_codec(env, env.args(2)?.u16()?, env.args(3)?)?
        return
      end
      if env.args.size() == 4 then
        _pair(env, arg.u16()?, env.args(2)?, env.args(3)?.u16()?)?
        return
      end
      let local = "127.0.0.1"
      let source = if arg == "source" then "localhost" else local end
      let sink = if arg == "sink" then "localhost" else local end
      let port: U16 =
        match arg
        | "source" | "sink" => 0
        | "peer-zero" | "revision" | "missing-codec" => 1
        | "zero-header" | "large-header" | "zero-keys" | "zero-outputs" => 1
        else arg.u16()?
        end
      let input =
        match arg
        | "zero-header" =>
          f.TCPSourceConfig[U32].framed(_BadHeader(0), source, 0)
        | "large-header" =>
          f.TCPSourceConfig[U32].framed(_BadHeader(1_048_577), source, 0)
        else f.TCPSourceConfig[U32].u32_be(_Size, source, 0)
        end
      let output = f.TCPSinkConfig[U32](_Length, sink, port)
      let pipeline = f.Fitzroy.source[U32]("Input", input)
      let max: USize = if arg == "zero-keys" then 0 else 3 end
      let sums =
        pipeline.key_by(_BySize).to[U32, _Sum](
          _Add, max where state_codec = _UnexpectedState(env.err))
      let limit: USize = if arg == "zero-outputs" then 0 else 1 end
      let app = sums.to[U32](_Once, limit).to_sink(output)
      match arg
      | "peer-zero" =>
        f.Fitzroy.build_application(
          env, "Typed", app, f.WorkerConfig.connect("v1", 0))
        return
      | "revision" =>
        f.Fitzroy.build_application(
          env, "Typed", app, f.WorkerConfig.listen("", 0))
        return
      | "missing-codec" =>
        f.Fitzroy.build_application(
          env, "Typed", app, f.WorkerConfig.listen("v1", 0))
        return
      end
      let local_app = app.with_codec[U32](_Unexpected(env.err))
      f.Fitzroy.build_application(env, "Typed", local_app)
    else
      env.exitcode(1)
    end

  fun _pair(env: Env, sink: U16, role: String, peer: U16) ? =>
    let worker =
      match role
      | "listen" => f.WorkerConfig.listen("typed/1", peer)
      | "connect" => f.WorkerConfig.connect("typed/1", peer)
      else error
      end
    let reader = _Reader(env.err, role)
    let counter = _Counter(env.err, role)
    let input = f.TCPSourceConfig[U32].u32_be(reader, "127.0.0.1", 0)
    let output = f.TCPSinkConfig[U32](_PairOutput, "127.0.0.1", sink)
    let app = f.Fitzroy.source[U32]("Input", input)
      .key_by(reader)
      .to[U32, _Sum](counter, 3 where state_codec = _UnexpectedState(env.err))
      .to[U32](_Expand, USize.max_value())
      .to_sink(output)
      .with_codec[U32](counter)
    f.Fitzroy.build_application(env, "Typed", app, worker)

  fun _replay_no_codec(env: Env, sink: U16, dir_arg: String) ? =>
    let plain_in = f.TCPSourceConfig[U32].u32_be(_Size, "127.0.0.1", 0)
    let output = f.TCPSinkConfig[U32](_Length, "127.0.0.1", sink)
    // Verify unparameterized defaults resolve to Plain.
    let plain_pipe: f.Pipeline[U32] = f.Fitzroy.source[U32]("Input", plain_in)
    let plain_keyed: f.KeyedPipeline[U32] = plain_pipe.key_by(_BySize)
    let plain_app: f.Application =
      plain_keyed.to[U32, _Sum](_Add, 3).to_sink(output)
    let _ = plain_app
    // Verify Replayable propagates through every stage and with_codec.
    let replay_in = f.ReplaySourceConfig[U32](_Size, "127.0.0.1", 0, "typed")
    let replay_pipe: f.Pipeline[U32, f.Replayable] =
      f.Fitzroy.replay_source[U32]("Input", replay_in)
    let committed: f.CommittedApplication =
      f.Fitzroy.to_committed_sink[U32](
        replay_pipe, _Unexpected(env.err), "72656365697665722d31323334353637")
    let registered: f.CommittedApplication =
      committed.with_codec[U32](_Unexpected(env.err))
    let original: _SingleWorker = f.Fitzroy
    let start: {(f.CheckpointConfig, String, U16)} val =
      f.Fitzroy~build_committed_application(env, "Typed", committed)
    let launch_pair: {(f.CheckpointConfig, String, U16, f.PeerConfig)} val =
      f.Fitzroy~build_committed_pair(env, "Typed", registered)
    let _ = (original, start, launch_pair)
    let replay_keyed: f.KeyedPipeline[U32, f.Replayable] =
      replay_pipe.key_by(_BySize)
    let replay_app: f.Application[f.Replayable] =
      replay_keyed.to[U32, _Sum](_Add, 3)
        .to[U32](_Once, 1)
        .to_sink(output)
        .with_codec[U32](_Unexpected(env.err))
    let dir = files.FilePath(files.FileAuth(env.root), dir_arg)
    let checkpoint =
      match \exhaustive\ f.MakeCheckpointConfig(dir, "typed/1", 10)
      | let cfg: f.CheckpointConfig => cfg
      | let _: f.CheckpointConfigError => error
      end
    if env.args(1)? == "verify-no-codec" then
      f.Fitzroy.verify_checkpoint(env, "Typed", replay_app, checkpoint)
    elseif env.args(1)? == "coord-no-codec" then
      let pair =
        replay_keyed.to[U32, _Sum](
          _Add, 3 where state_codec = _UnexpectedState(env.err))
          .to_sink(output)
      f.Fitzroy.build_recoverable_application(
        env, "Typed", pair, checkpoint, f.MakePeerConfig.listen(0))
    else
      let launch: {(f.Application[f.Replayable], f.CheckpointConfig)} val =
        f.Fitzroy~build_recoverable_application(env, "Typed" where peer = None)
      let _ = launch
      let status:
        {(f.Application[f.Replayable], f.CheckpointConfig, U16)} val =
        f.Fitzroy~build_recoverable_application_with_status(
          env, "Typed" where peer = None)
      let _ = status
      f.Fitzroy.build_recoverable_application(
        env, "Typed", replay_app, checkpoint)
    end

class \nodoc\ val _Reader
  let _err: OutStream
  let _role: String

  new val create(err: OutStream, role: String) =>
    _err = err
    _role = role

  fun decode(data: Array[U8] val): U32 ? =>
    if _role != "connect" then _err.print("wrong decoder owner") end
    _Size.decode(data)?

  fun apply(size: U32): String =>
    if _role != "connect" then _err.print("wrong selector owner") end
    _BySize(size)

class \nodoc\ val _Counter
  let _err: OutStream
  let _role: String

  new val create(err: OutStream, role: String) =>
    _err = err
    _role = role

  fun name(): String => "Sum"

  fun initial_state(): _Sum =>
    if _role != "listen" then _err.print("wrong state owner") end
    _Sum

  fun apply(size: U32, state: _Sum): U32 ? =>
    if _role != "listen" then _err.print("wrong computation owner") end
    _Add(size, state)?

  fun schema(): String => "size/1"

  fun encode(input: U32, writer: buffered.Writer): Array[ByteSeq] val =>
    if _role != "connect" then _err.print("wrong serializer owner") end
    writer.u32_be(input)
    writer.done()

  fun decode(data: Array[U8] val): U32 ? =>
    if _role != "listen" then _err.print("wrong deserializer owner") end
    if data.size() != 4 then error end
    let raw = data.read_u32(0)?
    ifdef littleendian then raw.bswap() else raw end

primitive \nodoc\ _Size
  fun decode(data: Array[U8] val): U32 ? =>
    if (data.size() > 0) and (data(0)? == 255) then error end
    data.size().u32()

class \nodoc\ val _BadHeader
  let _size: USize

  new val create(size: USize) => _size = size

  fun header_length(): USize => _size
  fun payload_length(header: Array[U8] iso): USize => 0
  fun decode(body: Array[U8] val): U32 => 0

primitive \nodoc\ _Length
  fun apply(size: U32, writer: buffered.Writer): Array[ByteSeq] val =>
    writer.u32_be(size)
    let chunks = writer.done()
    chunks.push("!")
    consume chunks

primitive \nodoc\ _BySize
  fun apply(size: U32): String => size.string()

class \nodoc\ _Sum
  var total: U32 = 0

primitive \nodoc\ _Add
  fun name(): String => "Sum"
  fun initial_state(): _Sum => _Sum

  fun apply(size: U32, state: _Sum): U32 ? =>
    if size == 4 then error end
    state.total = state.total +? size
    state.total

primitive \nodoc\ _Once
  fun name(): String => "Once"

  fun apply(input: U32): Iterator[U32] =>
    let items: Array[U32] val = [input]
    items.values()

class \nodoc\ val _Unexpected
  let _err: OutStream

  new val create(err: OutStream) => _err = err

  fun schema(): String =>
    _err.print("local schema lookup")
    "unused"

  fun encode(input: U32, writer: buffered.Writer): Array[ByteSeq] val =>
    _err.print("local encoding")
    []

  fun decode(data: Array[U8] val): U32 =>
    _err.print("local decoding")
    0

class \nodoc\ val _UnexpectedState
  let _err: OutStream

  new val create(err: OutStream) => _err = err

  fun schema(): String =>
    _err.print("unexpected state schema")
    "unused"

  fun encode(state: _Sum box, writer: buffered.Writer): Array[ByteSeq] val =>
    _err.print("unexpected state encoding")
    []

  fun decode(data: Array[U8] val): _Sum =>
    _err.print("unexpected state decoding")
    _Sum

// A total of five starts a long expansion. After the first result the
// listener keeps pulling values without waiting for another sink write.
primitive \nodoc\ _Expand
  fun name(): String => "Expand"

  fun apply(input: U32): Iterator[U32] =>
    if input == 5 then _Repeating else _Once(input) end

class \nodoc\ _Repeating is Iterator[U32]
  var _value: U32 = 5

  fun ref has_next(): Bool => true
  fun ref next(): U32 => _value = 0

primitive \nodoc\ _PairOutput
  fun apply(size: U32, writer: buffered.Writer): Array[ByteSeq] val =>
    if size == 0 then [] else _Length(size, writer) end
