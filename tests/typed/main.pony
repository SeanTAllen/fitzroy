"""
Exercise typed framing through an independent application.
"""
use buffered = "buffered"
use f = "fitzroy"

actor Main
  new create(env: Env) =>
    try
      let arg = env.args(1)?
      let local = "127.0.0.1"
      let source = if arg == "source" then "localhost" else local end
      let sink = if arg == "sink" then "localhost" else local end
      let port: U16 =
        match arg
        | "source" | "sink" => 0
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
      let sums = pipeline.key_by(_BySize).to[U32, _Sum](_Add, max)
      let limit: USize = if arg == "zero-outputs" then 0 else 1 end
      let app = sums.to[U32](_Once, limit).to_sink(output)
      let local_app = app.with_codec[U32](_Unexpected(env.err))
      f.Fitzroy.build_application(env, "Typed", local_app)
    else
      env.exitcode(1)
    end

primitive _Size
  fun decode(data: Array[U8] val): U32 ? =>
    if (data.size() > 0) and (data(0)? == 255) then error end
    data.size().u32()

class val _BadHeader
  let _size: USize

  new val create(size: USize) => _size = size

  fun header_length(): USize => _size
  fun payload_length(header: Array[U8] iso): USize => 0
  fun decode(body: Array[U8] val): U32 => 0

primitive _Length
  fun apply(size: U32, writer: buffered.Writer): Array[ByteSeq] val =>
    writer.u32_be(size)
    let chunks = writer.done()
    chunks.push("!")
    consume chunks

primitive _BySize
  fun apply(size: U32): String => size.string()

class _Sum
  var total: U32 = 0

primitive _Add
  fun name(): String => "Sum"
  fun initial_state(): _Sum => _Sum

  fun apply(size: U32, state: _Sum): U32 ? =>
    if size == 4 then error end
    state.total = state.total +? size
    state.total

primitive _Once
  fun name(): String => "Once"

  fun apply(input: U32): Iterator[U32] =>
    let items: Array[U32] val = [input]
    items.values()

class val _Unexpected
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
