"""
Forward the bodies of length-prefixed records to a TCP receiver.
"""
use buffered = "buffered"
use f = "fitzroy"

type Blob is Array[U8] val

actor Main
  new create(env: Env) =>
    try
      if env.args.size() != 2 then error end
      let arg = env.args(1)?
      let port = arg.u16()?
      if (port == 0) or (port.string() != arg) then error end
      let input = f.TCPSourceConfig[Blob].u32_be(_Decode, "127.0.0.1", 0)
      let output = f.TCPSinkConfig[Blob](_Encode, "127.0.0.1", port)
      let app = f.Fitzroy.source[Blob]("Input", input).to_sink(output)
      f.Fitzroy.build_application(env, "Passthrough", app)
    else
      env.err.print("usage: passthrough SINK_PORT")
      env.exitcode(1)
    end

primitive _Decode
  fun decode(data: Blob): Blob => data

primitive _Encode
  fun apply(data: Blob, writer: buffered.Writer): Array[ByteSeq] val =>
    writer.write(data)
    writer.done()
