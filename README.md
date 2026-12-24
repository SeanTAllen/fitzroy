# Fitzroy

Fitzroy is a stream processing library in Pony. It reads framed TCP records, decodes each record to an application value and sends the encoded result to a separate TCP receiver.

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

The [passthrough example](examples/passthrough/README.md) takes the receiver port on the command line. The [short frames example](examples/short_frames/README.md) shows how to read a different header. Both examples use OpenBSD netcat to send records.

## API Documentation

Start with [Fitzroy](fitzroy/fitzroy.pony). A [Pipeline](fitzroy/pipeline.pony) is immutable. Its `to_sink` method requires a sink for the pipeline's output type and returns a complete [Application](fitzroy/application.pony). Only a complete application can run. Each launch creates fresh connections.

Both endpoints require numeric IP addresses. Port zero lets the OS choose a listening port. The sink requires a nonzero port. The addresses `0.0.0.0` and `::` select all interfaces on the source. Pony connects to loopback for these addresses on the sink.

Use `TCPSourceConfig[A].u32_be` for a four-byte big-endian length. For another format, pass a [FramedSourceHandler](fitzroy/framed_source_handler.pony) to `TCPSourceConfig[A].framed`. At launch, Fitzroy calls `header_length()` to get the fixed header size. It must be between 1 byte and 1 MiB inclusive. For each record, `payload_length` receives the complete header and returns the body size. A header error stops the run.

The [decoder](fitzroy/source_handler.pony) receives one complete body, including an empty body for a zero length. A body can contain up to 1 MiB. The [encoder](fitzroy/tcp_sink_encoder.pony) receives a fresh writer and can return up to 64 buffers totaling at most 1 MiB. Empty buffers count toward the limit. A zero-byte result sends no bytes.

The worker allows 30 seconds for startup, 30 seconds to complete a partial frame, 30 seconds for a pending write and 30 seconds to close the output connection. It pauses input while a write is pending. It can wait indefinitely between frames.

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

`make build` compiles both examples, the test runner and fixtures in `build/release/`. Set `config=debug` to use `build/debug/`. Run `make integration` for process tests only. Both `make test` and `make integration` run the four deadline tests in pairs.

`make test` includes `make typecheck`. It compiles a valid application and checks the expected compiler errors from [six invalid calls](tests/negative/main.pony).
