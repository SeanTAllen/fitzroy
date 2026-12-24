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
        if (arg == "source") or (arg == "sink") then 0 else arg.u16()? end
      let input = f.TCPSourceConfig[U32].u32_be(_Size, source, 0)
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

primitive _Length
  fun apply(size: U32, writer: buffered.Writer): Array[ByteSeq] val =>
    writer.u32_be(size)
    let chunks = writer.done()
    chunks.push("!")
    consume chunks
