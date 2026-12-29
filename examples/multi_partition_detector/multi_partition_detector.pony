"""
Check the sequence of each input key and emit its last four numbers.
"""
use buffered = "buffered"
use f = "fitzroy"
use json = "json"
use time = "time"

actor Main
  new create(env: Env) =>
    try
      let port = _port(env.args(1)?)?
      if port == 0 then error end
      let worker =
        match env.args.size()
        | 2 => None
        | 4 =>
          let peer = _port(env.args(3)?)?
          match env.args(2)?
          | "listen" => f.WorkerConfig.listen("detector/1", peer)
          | "connect" if peer != 0 =>
            f.WorkerConfig.connect("detector/1", peer)
          else error
          end
        else error
        end
      let input = f.TCPSourceConfig[Reading].u32_be(Readings, "127.0.0.1", 0)
      let output = f.TCPSinkConfig[String](Frames, "127.0.0.1", port)
      let source = f.Fitzroy.source[Reading]("Detector", input)
      let traced = source.to(TraceID, 1)
      let windows = traced.key_by(ByKey).to(TraceWindow, 1_000_000)
      let app = windows.to_sink(output)
        .with_codec(Readings)
        .with_codec(TaggedReadings)
      f.Fitzroy.build_application(env, "multi_partition_detector", app, worker)
    else
      env.err.print(
        "usage: multi_partition_detector SINK_PORT [listen|connect PEER_PORT]")
      env.exitcode(1)
    end

  fun _port(text: String): U16 ? =>
    let port = text.u16()?
    if port.string() != text then error end
    port

class val Reading
  """
  A sequence number and its partition key.
  """
  let number: U64
  let key: String

  new val create(number': U64, key': String) ? =>
    """
    Require a UTF-8 key of 1 to 256 bytes.
    """
    number = number'
    key = _Key(key')?

primitive _Key
  fun apply(key: String): String ? =>
    if (key.size() == 0) or (key.size() > 256) then error end
    var i: USize = 0
    while i < key.size() do
      (let point, let width) = key.utf32(i.isize())?
      if (point == 0xFFFD) and (width == 1) then error end
      i = i + width.usize()
    end
    // A local key can outlive the receive buffer that contained it.
    key.clone()

primitive Readings is f.Codec[Reading]
  """
  Use the same payload for the source and the worker connection.
  """
  fun schema(): String => "reading/1"

  fun encode(input: Reading, writer: buffered.Writer): Array[ByteSeq] val =>
    writer .> u64_be(input.number) .> write(input.key).done()

  fun decode(data: Array[U8] val): Reading ? =>
    """
    Read an eight-byte big-endian number and a UTF-8 key of 1 to 256 bytes.
    Raise an error if the length or the UTF-8 encoding is invalid.
    """
    let key = String.from_array(data.trim(8))
    let raw = data.read_u64(0)?
    Reading(ifdef littleendian then raw.bswap() else raw end, key)?

class val Tagged
  """
  TraceID adds the same trace to every reading at depth one.
  """
  let reading: Reading

  new val create(reading': Reading) => reading = reading'

  fun trace(): String => ".TraceID-1"

primitive TaggedReadings is f.Codec[Tagged]
  """
  The type identifies the trace, so the worker sends only the reading.
  """
  fun schema(): String => "tagged-reading/1"

  fun encode(input: Tagged, writer: buffered.Writer): Array[ByteSeq] val =>
    Readings.encode(input.reading, writer)

  fun decode(data: Array[U8] val): Tagged ? => Tagged(Readings.decode(data)?)

primitive TraceID is f.StatelessComputation[Reading, Tagged]
  """
  Mark a reading before Fitzroy groups it with earlier readings.
  """
  fun name(): String => "TraceID"
  fun apply(input: Reading): Iterator[Tagged] => [Tagged(input)].values()

primitive ByKey is f.KeyExtractor[Tagged]
  """
  Keep the sequences for different keys separate.
  """
  fun apply(input: Tagged): String => input.reading.key

class History
  """
  The last four numbers for a key, with zeros in the unused positions.
  """
  var key: String = ""
  var oldest: U64 = 0
  var second: U64 = 0
  var third: U64 = 0
  var latest: U64 = 0

primitive TraceWindow is f.StateComputation[Tagged, String, History]
  """
  Stop on a missing, repeated or out-of-order number.
  """
  fun name(): String => "TraceWindow"
  fun initial_state(): History => History

  fun apply(input: Tagged, state: History): String ? =>
    """
    Return the updated history as JSON. Raise an error before changing the
    history if the key changes or the number breaks the sequence.
    """
    let reading = input.reading
    if reading.number != (state.latest +? 1) then error end
    if state.key == "" then
      state.key = reading.key
    elseif state.key != reading.key then
      error
    end
    state.oldest = state.second
    state.second = state.third
    state.third = state.latest
    state.latest = reading.number
    let key: String val = json.JSONPrinter.print(reading.key)
    let line = recover trn String(key.size() + 180) end
    line
      .> append("{\"key\": ")
      .> append(key)
      .> append(", \"value\": [")
      .> append(state.oldest.string())
      .> push(',')
      .> append(state.second.string())
      .> push(',')
      .> append(state.third.string())
      .> push(',')
      .> append(state.latest.string())
      .> append("], \"trace\": \"")
      .> append(input.trace())
      .> append(".TraceWindow-1\", \"ts\": \"")
      .> append(time.Time.nanos().string())
      .> append("\"}")
    consume line

primitive Frames
  """
  Prefix each JSON object with its four-byte big-endian length.
  """
  fun apply(line: String, writer: buffered.Writer): Array[ByteSeq] val =>
    writer .> u32_be(line.size().u32()) .> write(line).done()
