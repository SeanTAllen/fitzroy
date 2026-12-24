"""
The compiler must reject the invalid calls in this client.
"""
use buffered = "buffered"
use f = "fitzroy"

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
      keyed.to[String, _State](_WrongInput, 1)
      keyed.to[U32, _State](_Convert, 1)
      keyed.to[String, Array[U32]](_Convert, 1)
      let text = keyed.to[String, _State](_Convert, 1)
      text.to_sink(output)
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
