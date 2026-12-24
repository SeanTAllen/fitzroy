# Fitzroy

Fitzroy is a stream processing library in Pony. It reads framed TCP records and sends zero or more results per record to a separate TCP receiver.

## Status

Fitzroy is in development. Each run handles one input connection and one output connection. It has no replay or recovery yet.

## Installation

Fitzroy has no release yet. To use the development branch in a Corral project, follow these steps.

* Install [Corral](https://github.com/ponylang/corral).
* Run `corral add github.com/SeanTAllen/fitzroy.git --version main`.
* Run `corral fetch` to fetch the dependency.
* Add `use f = "fitzroy"` to your program.
* Run `corral run -- ponyc -Dopenssl_3.0.x` to compile your application.

## Dependencies

Use [ponyc 0.78.2](https://github.com/ponylang/ponyc/releases/tag/0.78.2), [Corral 0.9.2](https://github.com/ponylang/corral/releases/tag/0.9.2) and the OpenSSL 3 development libraries. Pony's `net` package requires an SSL backend even for these plaintext connections.

Corral fetches [MessagePack 0.8.0](https://github.com/ponylang/msgpack/tree/0.8.0) for the internal worker protocol.

## Usage

Start the TCP receiver first. This program connects to port 9001 and listens on an available loopback port. Each input record starts with an unsigned four-byte big-endian body length. The receiver gets just the body.

```pony
use buffered = "buffered"
use f = "fitzroy"

type Blob is Array[U8] val

actor Main
  new create(env: Env) =>
    let input = f.TCPSourceConfig[Blob].u32_be(_Decode, "127.0.0.1", 0)
    let output = f.TCPSinkConfig[Blob](_Encode, "127.0.0.1", 9001)
    let app = f.Fitzroy.source[Blob]("Input", input).to_sink(output)
    f.Fitzroy.build_application(env, "Passthrough", app)

primitive _Decode
  fun decode(data: Blob): Blob => data

primitive _Encode
  fun apply(data: Blob, writer: buffered.Writer): Array[ByteSeq] val =>
    [data]
```

The [passthrough example](examples/passthrough/README.md) takes the receiver port on the command line. The [short frames example](examples/short_frames/README.md) shows how to read a different header. The [Alphabet example](examples/alphabet/README.md) keeps a separate total for each letter. The [Word Count example](examples/word_count/README.md) updates each total as it extracts a word. All four examples use OpenBSD netcat to send records.

## API Documentation

Start with [Fitzroy](fitzroy/fitzroy.pony). A [Pipeline](fitzroy/pipeline.pony) is immutable. Its `to_sink` method requires a sink for the pipeline's output type and returns a complete [Application](fitzroy/application.pony). Only a complete application can run. Each launch creates fresh connections.

### Stateless computations

Use `Pipeline.to` to produce zero or more values for one input. In [Word Count](examples/word_count/word_count.pony), `Split` returns a fresh iterator for each frame.

```pony
let words = lines.to(Split where max_outputs = 524_288)
let totals = words.key_by(_ByWord).to(AddCount where max_keys = 1_000_000)
```

`Split` declares `is f.StatelessComputation[String, String]`. With a [StatelessComputation](fitzroy/stateless_computation.pony) that implements the same methods without that declaration, specify the output type with `.to[String](...)`.

An empty iterator skips the input. Each successful call to `next()` produces one value, even for `None` or an array. Fitzroy finishes all downstream work for that value before requesting another. An error from the computation or iterator stops the run. The receiver can already have earlier results from that frame.

Set a positive `max_outputs` for each stateless stage. This limit counts all values that the stage emits for one source frame. For example, if one frame splits into two lines, the word stage shares one allowance across both lines. A word counts even if a later stage skips it. If `has_next()` reports another value at the limit, the run stops before Fitzroy calls `next()`.

The worker holds one active iterator per stateless stage at most. An iterator that builds a full array still uses memory for all of its elements. Keep each callback short. The worker cannot interrupt a callback or enforce an overall processing deadline for a frame.

### Keyed state

Add a stage between the source and sink to update a separate value for each key. In [Alphabet](examples/alphabet/alphabet.pony), the input type is `Votes`. The output type is `LetterTotal`.

```pony
let totals = votes.key_by(ByLetter).to(AddVotes where max_keys = 26)
let app = totals.to_sink(output)
```

`key_by` takes a [KeyExtractor](fitzroy/key_extractor.pony) and returns a [KeyedPipeline](fitzroy/keyed_pipeline.pony). Call `to` with a [StateComputation](fitzroy/state_computation.pony) before you attach a sink. Each successful call to the computation returns one value. An array or `None` also counts as one value.

`AddVotes` declares `is f.StateComputation[Votes, LetterTotal, LetterState]`. This lets Pony infer the output and state types. If you implement the methods without that declaration, use `.to[LetterTotal, LetterState](AddVotes where max_keys = 26)`.

Fitzroy compares the bytes of the key strings. Each stage calls `initial_state()` once for each new key it accepts. It processes inputs in stream order. A new run starts with empty tables, even when you reuse an application. Fitzroy retries a blocked write with the same encoded buffers.

Set a positive `max_keys` for each stage. At capacity, the stage can still update existing keys. A new key stops the run before the stage creates state for it. The limit counts entries. It does not limit the size of a key or its state. A string slice can keep its entire backing buffer alive.

A computation error also stops the run. Fitzroy reports the stage number and name. Stage numbers start at 1 after the source. Fitzroy does not roll back earlier updates.

### Worker codecs

Worker transport is in development. You can register a [Codec](fitzroy/codec.pony) for each custom stream type. Local runs ignore these registrations. Fitzroy currently runs one worker.

```pony
let app = totals.to_sink(output)
  .with_codec[Votes](VotesWire)
  .with_codec[LetterTotal](LetterTotalWire)
```

Each call to `Application.with_codec` returns a new application. Register each type once, even when several stages use it. Fitzroy supplies codecs for `String` and `Array[U8] val`. The codecs preserve the original bytes, including NUL and invalid UTF-8.

Give each combination of type and format revision a unique, nonempty schema name such as `votes/1`. The built-in codecs reserve `fitzroy/string/1` and `fitzroy/bytes/1`.

Change the schema name when the format changes. A codec converts one value to a sequence of buffers and back. The decoded value must give downstream stages the same data and key bytes. An empty encoding still represents one value. Raise an error if the codec cannot encode or decode the value.

The worker tests split a pipeline at each possible boundary. Two independent drivers exchange MessagePack records in one process. A record carries a transfer sequence number and the original frame number. If the pipeline splits after key selection, the record also carries the key. These tests exercise the worker protocol without a peer connection.

The worker tests also compare two job descriptions in memory. Each description includes the application and source names, endpoint addresses and ports, framing mode and header length, stage names and limits, codec schemas and the selected boundary. Each description includes a nonempty application revision. A change to how a custom handler interprets a header requires a new revision. The encoded description can use up to 1 MiB. This limit excludes the handshake header.

For distributed execution, each value must fit in 1 MiB across at most 64 buffers. A key has a separate 1 MiB allowance. Fitzroy checks the key at extraction and checks the encoded value on transfer. Stages on the same worker can pass a value directly, so a size error can depend on placement. Local runs retain the input and output limits below.

### TCP connections

Both endpoints require numeric IP addresses. Port zero lets the OS choose a listening port. The sink requires a nonzero port. The addresses `0.0.0.0` and `::` select all interfaces on the source. Pony connects to loopback for these addresses on the sink.

Use `TCPSourceConfig[A].u32_be` for a four-byte big-endian length. For another format, pass a [FramedSourceHandler](fitzroy/framed_source_handler.pony) to `TCPSourceConfig[A].framed`. At launch, Fitzroy calls `header_length()` to get the fixed header size. It must be between 1 byte and 1 MiB inclusive. For each record, `payload_length` receives the complete header and returns the body size. A header error stops the run.

The [decoder](fitzroy/source_handler.pony) receives one complete body, including an empty body for a zero length. A body can contain up to 1 MiB. The [encoder](fitzroy/tcp_sink_encoder.pony) receives a fresh writer and can return up to 64 buffers totaling at most 1 MiB. Empty buffers count toward the limit. A zero-byte result sends no bytes.

The worker allows 30 seconds for startup, 30 seconds to complete a partial frame, 30 seconds for a pending write and 30 seconds to close the output connection. It pauses input until it finishes processing the current frame and completes all writes for that frame. It can wait indefinitely between frames.

Close the sender's write side to end input. The receiver must read through the end of the stream and close its connection. The worker reports the number of decoded records on success. A TCP close cannot distinguish every network failure from normal end of input. The count cannot establish receipt at the peer.

A truncated or oversized frame, a decode error, an output limit violation or a timeout stops the run. The run also fails if the worker detects a receiver close before it starts closing the output connection. On failure, the worker prints a diagnostic on stderr and sets a nonzero process exit code.

## Build and test

The test harness needs two physical CPU cores, Linux with kernel 5.3 or later and GNU Make. Run these commands from the project root.

```sh
corral fetch
make lint
make test
make test config=debug
```

`make build` compiles the examples, the test runner and fixtures in `build/release/`. Set `config=debug` to use `build/debug/`. Run `make integration` for process tests only. Both `make test` and `make integration` run the four deadline tests in pairs.

`make test` includes `make typecheck`. It compiles a valid application and checks the expected compiler errors from [twenty invalid calls](tests/negative/main.pony).
