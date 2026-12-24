"""
Read a marker and a one-byte length. Append a newline to each body.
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
      let input = f.TCPSourceConfig[String].framed(_Frame, "127.0.0.1", 0)
      let output = f.TCPSinkConfig[String](_Line, "127.0.0.1", port)
      let app = f.Fitzroy.source[String]("Input", input).to_sink(output)
      f.Fitzroy.build_application(env, "ShortFrames", app)
    else
      env.err.print("usage: short_frames SINK_PORT")
      env.exitcode(1)
    end

primitive _Frame is f.FramedSourceHandler[String]
  fun header_length(): USize => 2

  fun payload_length(header: Array[U8] iso): USize ? =>
    if header(0)? != 'F' then error end
    header(1)?.usize()

  fun decode(body: Array[U8] val): String => String.from_array(body)

primitive _Line
  fun apply(body: String, writer: buffered.Writer): Array[ByteSeq] val =>
    [body; "\n"]
