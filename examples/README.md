# Examples

Each directory contains a standalone Pony program.

## [passthrough](passthrough/)

Reads length-prefixed records from a sender and forwards the bodies to a separate TCP receiver. It connects a `TCPSourceConfig.u32_be` source to a `TCPSinkConfig` sink with `Pipeline.to_sink`. The receiver gets the bodies in order. Empty records contribute to the count even though they produce no bytes.
