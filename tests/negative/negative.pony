"""
The compiler must reject the invalid calls in this client.
"""
use buffered = "buffered"
use f = "fitzroy"
use files = "files"

actor Main
  new create(env: Env) =>
    try
      let port = env.args(1)?.u16()?
      let input = f.TCPSourceConfig[U32].u32_be(_Size, "127.0.0.1", 0)
      let output = f.TCPSinkConfig[U32](_Length, "127.0.0.1", port)
      let pipeline = f.Fitzroy.source[U32]("Input", input)
      let app = pipeline.to_sink(output)
      f.Fitzroy.build_application(env, "Typed", pipeline)
      app.to_sink(output)
      let sink = f.TCPSinkConfig[String](_Text, "127.0.0.1", port)
      pipeline.to_sink(sink)
      f.TCPSourceConfig[Array[U8]].u32_be(_Mutable, "127.0.0.1", 0)
      f.TCPSourceConfig[U32].framed(_Size, "127.0.0.1", 0)
      let handler: _MutableHandler ref = _MutableHandler
      f.TCPSourceConfig[U32].framed(handler, "127.0.0.1", 0)
      pipeline.key_by(_BadKey)
      let keyed = pipeline.key_by(_Key)
      keyed.to_sink(output)
      pipeline.collect().to_sink(output)
      pipeline.local_collect().to[String, _State](_WrongInput, 1)
      keyed.to[String, _State](_WrongInput, 1)
      keyed.to[U32, _State](_Convert, 1)
      keyed.to[String, Array[U32]](_Convert, 1)
      let text = keyed.to[String, _State](_Convert, 1)
      text.to_sink(output)
      let builder = f.Fitzroy.range_windows(10)
      builder.over[U32, String, _State](_MutatingOutput)
      let windows: f.RangeWindows[U32, String, _State] = builder.over(_Sum)
      keyed.to_window[String, _State](windows, 1, _WrongStateEncode)
      keyed.to_window[String, _State](windows, 1).to_sink(output)
      builder.with_late_data_policy(U16(1))
      f.Fitzroy.count_windows(4).with_late_data_policy(f.LateDataPolicy.drop())
      let sessions = f.Fitzroy.ephemeral_windows(1, 0)
      let place = f.LateDataPolicy.place_in_oldest_window()
      sessions.with_late_data_policy(place)
      let counts = f.Fitzroy.count_windows(4).over(_Sum)
      f.Fitzroy.count_windows(4).aligned()
      keyed.to_window(counts, 1).to_sink(output)
      let strings = f.Fitzroy.count_windows(4).over(_StringSum)
      keyed.to_window[String, _State](strings, 1)
      pipeline.to[String](_InputMismatch, 1)
      pipeline.to[U32](_Words, 1)
      pipeline.to[Array[U32]](_MutableResult, 1)
      let words = pipeline.to[String](_Words, 1)
      words.key_by(_Key)
      words.to_sink(output)
      app.with_codec[U32](_WrongEncode)
      app.with_codec[U32](_WrongDecode)
      app.with_codec[Array[U8]](_Mutable)
      f.Fitzroy.build_application(env, "Typed", app, port)
      f.WorkerConfig.listen("v1", port.u32())
      keyed.to[String, _State](_Convert, 1, _WrongStateEncode)
      keyed.to[String, _State](_Convert, 1, _WrongStateDecode)
      keyed.to(_InferredConvert where max_keys = 1,
        state_codec = _WrongStateEncode)
      let state_codec: _MutableStateCodec ref = _MutableStateCodec
      keyed.to[String, _State](_Convert, 1, state_codec)
      keyed.to[String, _State](_Convert, 1, _MutatingStateCodec)
      let bad_state_codec: (f.StateCodec[U32] | None) = None
      let replay_input = f.ReplaySourceConfig[U32](_Size, "127.0.0.1", 0, "s1")
      let replay_pipe = f.Fitzroy.replay_source[U32]("Input", replay_input)
      let replay_keys = replay_pipe.key_by(_Key)
      keyed.merge[U32](replay_keys)
      let joined = keyed.merge[String](words.key_by(_BadKey))
      joined.to[String, _State](_Convert, 1)
      let merged = keyed.merge[U32](keyed).to[String, _State](_Convert, 1)
      f.Fitzroy.build_merged_application(env, "Typed", merged)
      let ready = merged.to_sink(sink)
      f.Fitzroy.build_application(env, "Typed", ready)
      let wrong_peer = f.MakePeerConfig.listen(0)
      f.Fitzroy.build_merged_application(env, "Typed", ready, wrong_peer)
      let replay_merge = replay_keys.merge[U32](replay_keys)
        .to[String, _State](_Convert, 1).to_sink(sink)
      f.Fitzroy.build_merged_application(env, "Typed", replay_merge)
      f.Fitzroy.build_merged_application_with_status(
        env, "Typed", ready, 0, wrong_peer)
      f.Fitzroy.build_merged_application_with_status(
        env, "Typed", replay_merge, 0)
      f.Fitzroy.to_sinks[U32](pipeline)
      f.Fitzroy.to_sinks[U32](pipeline, output, [sink])
      f.Fitzroy.to_sinks[U32](replay_pipe, output, [])
      merged.to_sinks(sink, [output])
      let replay_many = replay_keys.merge[U32](replay_keys)
        .to[String, _State](_Convert, 1).to_sinks(sink, [sink])
      f.Fitzroy.build_merged_application(env, "Typed", replay_many)
      let replay_app =
        replay_pipe.to[U32](_Echo, 1)
          .key_by(_Key)
          .to[String, _State](_Convert, 1)
          .to_sink(sink)
          .with_codec[U32](_GoodCodec)
      let plain_full =
        pipeline.to[U32](_Echo, 1)
          .key_by(_Key)
          .to[String, _State](_Convert, 1)
          .to_sink(sink)
          .with_codec[U32](_GoodCodec)
      let ckpt_dir = files.FilePath(files.FileAuth(env.root), ".")
      f.CheckpointConfig._create(ckpt_dir, "v1", 1)
      let raw_ckpt = f.MakeCheckpointConfig(ckpt_dir, "v1", 1)
      f.Fitzroy.build_recoverable_application(
        env, "Typed", replay_app, raw_ckpt)
      match raw_ckpt
      | let checkpoint: f.CheckpointConfig =>
        f.Fitzroy.build_recoverable_application(
          env, "Typed", replay_pipe, checkpoint)
        f.Fitzroy.build_recoverable_application(
          env, "Typed", plain_full, checkpoint)
        f.Fitzroy.build_application(env, "Typed", replay_app)
        f.Fitzroy.build_application(
          env, "Typed", replay_app, f.WorkerConfig.listen("v1", 0))
        f.PeerConfig._create(false, 0)
        let peer = f.MakePeerConfig.listen(0)
        f.Fitzroy.build_application(env, "Typed", plain_full, peer)
        f.Fitzroy.build_recoverable_application(
          env, "Typed", plain_full, checkpoint, peer)
        f.Fitzroy.build_recoverable_application_with_status(
          env, "Typed", plain_full, checkpoint, 0)
        f.Fitzroy.build_recoverable_application_with_status(
          env, "Typed", replay_app, checkpoint, 0,
          f.WorkerConfig.listen("v1", 0))
        f.Fitzroy.build_recoverable_application(
          env, "Typed", replay_app, checkpoint, f.WorkerConfig.listen("v1", 0))
        f.Fitzroy.build_recoverable_application(
          env, "Typed", replay_app, checkpoint, f.MakePeerConfig.connect(1))
        f.Fitzroy.source[U32]("Input", replay_input)
        f.Fitzroy.replay_source[U32]("Input", input)
        f.ReplaySourceConfig[U32].framed(_Size, "127.0.0.1", 0, "s1")
        f.ReplaySourceConfig[Array[U8]](_Mutable, "127.0.0.1", 0, "s1")
        let job = f.Fitzroy.to_committed_sink[U32](replay_pipe, _GoodCodec, "")
        f.Fitzroy.to_committed_sink[U32](pipeline, _GoodCodec, "")
        f.Fitzroy.to_committed_sink[U32](replay_pipe, _WrongEncode, "")
        f.Fitzroy.to_committed_sink[U32](replay_pipe, _WrongDecode, "")
        f.Fitzroy.init_committed_application(env, "", replay_app, ckpt_dir, "")
        f.Fitzroy.build_committed_application(
          env, "", replay_app, checkpoint, "", 1)
        f.Fitzroy.build_application(env, "", job)
        f.Fitzroy.build_recoverable_application(env, "", job, checkpoint)
        f.Fitzroy.build_recoverable_application(env, "", job, checkpoint, peer)
        f.Fitzroy.build_committed_application(
          env, "", job, checkpoint, "", 1, peer)
        let bad_mode: (f.Application[String] | None) = None
        let either: (f.Application[f.SourceMode] | None) = None
        match either
        | let any: f.Application[f.SourceMode] =>
          f.Fitzroy.build_application(env, "Typed", any)
          f.Fitzroy.build_recoverable_application(env, "Typed", any, checkpoint)
        end
      end
    else
      env.exitcode(1)
    end

primitive _Size
  fun header_length(): USize => 1

  fun decode(data: Array[U8] val): U32 ? =>
    if (data.size() > 0) and (data(0)? == 255) then error end
    data.size().u32()

primitive _Length
  fun apply(size: U32, writer: buffered.Writer): Array[ByteSeq] val =>
    writer.u32_be(size)
    writer.done()

primitive _Text
  fun apply(text: String, writer: buffered.Writer): Array[ByteSeq] val =>
    [text]

primitive _Mutable
  fun decode(data: Array[U8] val): Array[U8] => data.clone()

class ref _MutableHandler
  fun header_length(): USize => 1
  fun payload_length(header: Array[U8] iso): USize ? => header(0)?.usize()
  fun decode(data: Array[U8] val): U32 => data.size().u32()

primitive _BadKey
  fun apply(input: String): String => input

primitive _Key
  fun apply(input: U32): String => input.string()

class _State
  var total: U32 = 0

primitive _WrongInput
  fun name(): String => "Text"
  fun initial_state(): _State => _State
  fun apply(input: String, state: _State): String => input

primitive _Convert
  fun name(): String => "Convert"
  fun initial_state(): _State => _State
  fun apply(input: U32, state: _State): String => input.string()

primitive _Words
  fun name(): String => "Words"
  fun apply(input: U32): Iterator[String] => Array[String].values()

primitive _InputMismatch
  fun name(): String => "Input"
  fun apply(input: String): Iterator[String] => Array[String].values()

primitive _MutableResult
  fun name(): String => "Mutable"

  fun apply(input: U32): Iterator[Array[U32]] =>
    Array[Array[U32]].values()

primitive _WrongEncode
  fun schema(): String => "wrong"

  fun encode(input: String, writer: buffered.Writer): Array[ByteSeq] val =>
    [input]

  fun decode(data: Array[U8] val): U32 => 0

primitive _WrongDecode
  fun schema(): String => "wrong"

  fun encode(input: U32, writer: buffered.Writer): Array[ByteSeq] val =>
    [input.string()]

  fun decode(data: Array[U8] val): String => String.from_array(data)

class _OtherState
  var count: U64 = 0

primitive _InferredConvert is f.StateComputation[U32, String, _State]
  fun name(): String => "Convert"
  fun initial_state(): _State => _State
  fun apply(input: U32, state: _State): String => input.string()

primitive _WrongStateEncode
  fun schema(): String => "wrong"

  fun encode(state: _OtherState box, writer: buffered.Writer)
    : Array[ByteSeq] val
  =>
    []

  fun decode(data: Array[U8] val): _State => _State

primitive _WrongStateDecode
  fun schema(): String => "wrong"

  fun encode(state: _State box, writer: buffered.Writer): Array[ByteSeq] val =>
    []

  fun decode(data: Array[U8] val): _OtherState => _OtherState

class ref _MutableStateCodec
  fun schema(): String => "mutable"

  fun encode(state: _State box, writer: buffered.Writer): Array[ByteSeq] val =>
    []

  fun decode(data: Array[U8] val): _State => _State

primitive _MutatingStateCodec
  fun schema(): String => "mutating"

  fun encode(state: _State ref, writer: buffered.Writer): Array[ByteSeq] val =>
    state.total = 0
    []

  fun decode(data: Array[U8] val): _State => _State

primitive _Echo
  fun name(): String => "Echo"
  fun apply(input: U32): Iterator[U32] => Array[U32].values()

primitive _GoodCodec
  fun schema(): String => "u32/1"

  fun encode(input: U32, writer: buffered.Writer): Array[ByteSeq] val =>
    writer.u32_be(input)
    writer.done()

  fun decode(data: Array[U8] val): U32 => 0

primitive \nodoc\ _Sum is f.Aggregation[U32, String, _State]
  fun name(): String => "Sum"
  fun initial_accumulator(): _State => _State
  fun update(input: U32, acc: _State) => acc.total = acc.total + input
  fun combine(left: _State box, right: _State box): _State =>
    let result = _State
    result.total = left.total + right.total
    result
  fun output(key: String, last: U64, acc: _State box): String =>
    acc.total.string()

primitive \nodoc\ _MutatingOutput
  fun name(): String => "Mutating"
  fun initial_accumulator(): _State => _State
  fun update(input: U32, acc: _State) => acc.total = acc.total + input
  fun combine(left: _State box, right: _State box): _State =>
    _Sum.combine(left, right)
  fun output(key: String, last: U64, acc: _State): String =>
    acc.total = 0
    acc.total.string()

primitive \nodoc\ _StringSum is f.Aggregation[String, String, _State]
  fun name(): String => "String Sum"
  fun initial_accumulator(): _State => _State
  fun update(input: String, acc: _State) => acc.total = acc.total + 1
  fun combine(left: _State box, right: _State box): _State =>
    _Sum.combine(left, right)
  fun output(key: String, last: U64, acc: _State box): String =>
    acc.total.string()
