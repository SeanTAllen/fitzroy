"""
Forward each length-prefixed body with four zero bytes after it.
"""
use buffered = "buffered"
use f = "fitzroy"

type _Blob is Array[U8] val

actor Main
  new create(env: Env) =>
    try
      let port = _port(env.args(1)?)?
      if port == 0 then error end
      var argc = env.args.size()
      let status =
        if (argc >= 4) and (env.args(argc - 2)? == "status") then
          argc = argc - 2
          _port(env.args(argc + 1)?)?
        end
      let worker =
        match argc
        | 2 => None
        | 4 =>
          let peer = _port(env.args(3)?)?
          match env.args(2)?
          | "listen" => f.WorkerConfig.listen("forward/1", peer)
          | "connect" if peer != 0 => f.WorkerConfig.connect("forward/1", peer)
          else error
          end
        else error
        end
      let input = f.TCPSourceConfig[_Blob].u32_be(_Decode, "127.0.0.1", 0)
      let output = f.TCPSinkConfig[_Blob](_Encode, "127.0.0.1", port)
      let blobs = f.Fitzroy.source[_Blob]("Input", input)
      let app = blobs.to[_Blob](_Identity, 1).to_sink(output)
      let name = "Multiworker Forwarding"
      match status
      | let service: U16 =>
        f.Fitzroy.build_application_with_status(env, name, app, service, worker)
      else f.Fitzroy.build_application(env, name, app, worker)
      end
    else
      env.err.print(
        "usage: multi_worker_forwarding SINK_PORT " +
        "[listen|connect PEER_PORT] [status PORT]")
      env.exitcode(1)
    end

  fun _port(text: String): U16 ? =>
    let port = text.u16()?
    if port.string() != text then error end
    port

primitive _Decode
  fun decode(body: _Blob): _Blob => body

primitive _Identity is f.StatelessComputation[_Blob, _Blob]
  fun name(): String => "Identity"

  fun apply(body: _Blob): Iterator[_Blob] => [body].values()

primitive _Encode
  fun apply(body: _Blob, writer: buffered.Writer): Array[ByteSeq] val =>
    writer .> write(body) .> u32_be(0).done()
