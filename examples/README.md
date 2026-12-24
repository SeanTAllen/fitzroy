# Examples

Each directory contains a standalone Pony program.

## [passthrough](passthrough/)

Reads length-prefixed records from a sender and forwards the bodies in order to a separate TCP receiver. It connects a `TCPSourceConfig.u32_be` source to a `TCPSinkConfig` sink with `Pipeline.to_sink`. Empty records contribute to the count even though they produce no bytes. Start here if you're new to the library.

## [short_frames](short_frames/)

Uses `TCPSourceConfig.framed` with a `FramedSourceHandler` to read a marker and a one-byte length. The receiver gets a newline after each body. An empty body produces a blank line.
