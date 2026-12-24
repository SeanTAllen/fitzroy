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
        | "zero-header" | "large-header" => 1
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
      let app = pipeline.to_sink(output)
      f.Fitzroy.build_application(env, "Typed", app)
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
