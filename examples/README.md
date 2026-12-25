# Examples

Each directory contains a standalone Pony program. Start with passthrough, then try a custom header, keyed state and finally a computation with multiple outputs.

## [passthrough](passthrough/)

Reads length-prefixed records from a sender and forwards the bodies in order to a separate TCP receiver. It connects a `TCPSourceConfig.u32_be` source to a `TCPSinkConfig` sink with `Pipeline.to_sink`. Empty records contribute to the count even though they produce no bytes. Start here if you're new to the library.

## [short_frames](short_frames/)

Uses `TCPSourceConfig.framed` with a `FramedSourceHandler` to read a marker and a one-byte length. The receiver gets a newline after each body. An empty body produces a blank line.

## [alphabet](alphabet/)

Keeps a running total for each lowercase ASCII letter. Use this example to see how `key_by` selects state and how `to` changes the pipeline's output type from `Votes` to `LetterTotal`. The example registers a worker codec for each type.

## [word_count](word_count/)

Splits each frame into words and counts each word across frames. Use `Pipeline.to` with a `StatelessComputation` to send several values from a single input to a keyed stage. Run the same program in one process or use `WorkerConfig` to split the pipeline across two processes on loopback. The worker codec for `WordTotal` reuses the word buffer, and `WordCounts` implements `StateCodec` for `WordState`.
