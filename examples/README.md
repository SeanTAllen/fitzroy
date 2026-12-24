# Examples

Each directory contains a standalone Pony program.

## [passthrough](passthrough/)

Accepts one loopback connection and returns each length-prefixed payload without its header. The connection actor calls `net.TCPConnection.mute()` to pause reads until the current write completes. It counts empty records even though they add no bytes to the response.
