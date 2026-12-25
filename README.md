# Fitzroy

Fitzroy is a stream processing library in Pony. It reads framed TCP records and sends zero or more results per record to a separate TCP receiver.

## Status

Fitzroy is in development. Run a pipeline in one process or split it across two processes on the same host. Each run handles one input connection and one output connection. It has no replay or recovery yet.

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

Set a positive `max_keys` for each stage. At capacity, the stage can still update existing keys. A new key stops the run before the stage creates state for it. The limit counts entries and does not limit the size of in-memory state. In local runs without checkpoints, Fitzroy also does not limit key size or clone newly stored keys, so a string slice can keep its entire backing buffer alive.

A computation error also stops the run. Fitzroy reports the stage number and name. Stage numbers start at 1 after the source. Fitzroy does not roll back earlier updates.

Pass an optional [StateCodec](fitzroy/state_codec.pony) as `state_codec` on `KeyedPipeline.to` to encode and restore a stage's mutable state for checkpoints. In [Word Count](examples/word_count/word_count.pony), `WordCounts` encodes a read-only `WordState box` as eight big-endian bytes and decodes eight bytes into a fresh mutable counter.

```pony
let totals = words.key_by(_ByWord).to(
  AddCount where max_keys = 1_000_000, state_codec = WordCounts)
```

Checkpoints are not enabled yet. Fitzroy does not call `state_codec` in local or two-worker runs without checkpoints. Give each state codec a stable, nonempty schema name and change the name when the format changes. When checkpointing is enabled, Fitzroy enforces a 1 MiB key limit and clones each newly stored key during live processing. It checks encoded state limits when writing a checkpoint. Each encoded state value must fit in 1 MiB across at most 64 buffers. Empty buffers count toward the 64-buffer limit. An empty encoding still represents one state value.

If you declare a structural interface for `KeyedPipeline.to`, include the third parameter `state_codec: (f.StateCodec[S] | None) = None`.

### Two workers

Run two copies of the same executable on a trusted host. Pass a [WorkerConfig](fitzroy/worker_config.pony) as the fourth argument to `Fitzroy.build_application`. Omit the argument to run locally. The [Word Count example](examples/word_count/README.md) shows both modes.

If you declare a structural interface for `build_application`, include the fourth parameter `worker: (f.WorkerConfig | None) = None`. To keep a local callback that takes only an application, use `f.Fitzroy~build_application(env, name where worker = None)`.

Start the sink receiver first. In the first process, use a listening worker.

```pony
let worker = f.WorkerConfig.listen("word-count/1", 0)
f.Fitzroy.build_application(env, "Word Count", app, worker)
```

The worker prints `peer 127.0.0.1 PORT`. Pass that port as a nonzero `U16` to the second process.

```pony
let worker = f.WorkerConfig.connect("word-count/1", port)
f.Fitzroy.build_application(env, "Word Count", app, worker)
```

The peer connection uses plaintext TCP on IPv4 loopback. Fitzroy does not authenticate the processes. After each worker validates its configuration and binds its stages, it has 30 seconds to complete network setup. This includes the connection from the input sender.

Before opening either application socket, the workers compare the application and source names, endpoint addresses and ports, framing mode and header length, stage names and limits, codec schemas for the stream types in the pipeline and where the pipeline splits. Use the same spelling for addresses. Each encoded job description can use up to 1 MiB, excluding the handshake header.

Give both workers the same nonempty application revision. Change it when you change callback behavior. For example, two handlers can interpret the same four header bytes differently. Fitzroy cannot detect that change from the header length.

Fitzroy splits the pipeline automatically. The listening worker connects to the sink. The connecting worker opens the input listener and prints `listening` and `ready` as in a local run. In Word Count, the connecting worker decodes each input frame. The listening worker splits the text and updates the counters.

The connecting worker waits for the listening worker to finish each transfer. During processing, the listening worker sends a progress message every 10 seconds if no peer write is pending. Once the connecting worker finishes writing a transfer, it stops the run if it receives neither progress nor completion for 30 seconds. Progress messages indicate that the network actor can respond. A computation can still take an unlimited amount of time.

Check both process exit codes. Each worker prints `records COUNT` on success. The count includes every original input frame, even a frame that produces no output. A failure during the final exchange can leave one process reporting success while the other fails. Fitzroy does not retry the connection or roll back output.

### Worker codecs

Register a [Codec](fitzroy/codec.pony) for each custom stream type before a two-worker run. Fitzroy checks every possible boundary at startup. Local runs ignore these registrations.

```pony
let app = totals.to_sink(output)
  .with_codec[Votes](VotesWire)
  .with_codec[LetterTotal](LetterTotalWire)
```

Each call to `Application.with_codec` returns a new application. Register each type once, even when several stages use it. Fitzroy supplies codecs for `String` and `Array[U8] val`. The codecs preserve the original bytes, including NUL and invalid UTF-8.

Give each combination of type and format revision a unique, nonempty schema name such as `votes/1`. The built-in codecs reserve `fitzroy/string/1` and `fitzroy/bytes/1`.

Change the schema name when the format changes. A codec converts one value to a sequence of buffers and back. The decoded value must give downstream stages the same data and key bytes. An empty encoding still represents one value. Raise an error if the codec cannot encode or decode the value.

Workers exchange MessagePack records. Each record carries a transfer sequence number and the original frame number. If the pipeline splits after key selection, the record also carries the key.

Each encoded value sent between workers must fit in 1 MiB across at most 64 buffers. A key has a separate 1 MiB allowance. Fitzroy checks the key at extraction and checks the encoded value on transfer. Stages on the same worker can pass a value directly, so a size error can depend on placement. Local runs retain the input and output limits below.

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

`make build` compiles the examples, the test runner and fixtures in `build/release/`. Set `config=debug` to use `build/debug/`. Run `make integration` for process tests only. `make test` and `make integration` run tests sequentially. When tests overlap, a child process can keep another test’s socket open.

`make test` includes `make typecheck`. `make typecheck` compiles a valid application and checks the expected compiler errors from [invalid calls](tests/negative/negative.pony).
