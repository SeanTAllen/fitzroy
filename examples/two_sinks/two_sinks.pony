"""
Send each vote total to a text receiver and a binary receiver.
"""
use a = "../alphabet"
use buffered = "buffered"
use f = "fitzroy"

actor Main
  new create(env: Env) =>
    try
      let text = _port(env.args(1)?)?
      let binary = _port(env.args(2)?)?
      if (text == 0) or (binary == 0) then error end
      let worker =
        match env.args.size()
        | 3 => None
        | 5 =>
          let peer = _port(env.args(4)?)?
          match env.args(3)?
          | "listen" => f.WorkerConfig.listen("votes/1", peer)
          | "connect" if peer != 0 => f.WorkerConfig.connect("votes/1", peer)
          else error
          end
        else error
        end
      let input = f.TCPSourceConfig[a.Votes].u32_be(a.VotesWire, "127.0.0.1", 0)
      let lines = f.TCPSinkConfig[a.LetterTotal](_Lines, "127.0.0.1", text)
      let records = f.TCPSinkConfig[a.LetterTotal](_Record, "127.0.0.1", binary)
      let votes = f.Fitzroy.source[a.Votes]("Input", input)
      let totals = votes.local_key_by(a.ByLetter).to(a.AddVotes, 26)
      let app = f.Fitzroy.to_sinks[a.LetterTotal](totals, lines, [records])
        .with_codec[a.Votes](a.VotesWire)
        .with_codec[a.LetterTotal](a.LetterTotalWire)
      f.Fitzroy.build_application(env, "Votes", app, worker)
    else
      env.err.print(
        "usage: two_sinks TEXT_PORT BINARY_PORT [listen|connect PORT]")
      env.exitcode(1)
    end

  fun _port(arg: String): U16 ? =>
    let port = arg.u16()?
    if port.string() != arg then error end
    port

primitive _Lines
  fun apply(total: a.LetterTotal, writer: buffered.Writer)
    : Array[ByteSeq] val
  =>
    writer .> u8(total.letter) .> write(" ") .> write(total.count.string())
      .> write("\n").done()

primitive _Record
  fun apply(total: a.LetterTotal, writer: buffered.Writer)
    : Array[ByteSeq] val
  =>
    writer .> u8(total.letter) .> u64_be(total.count).done()
