# Multiworker forwarding

Each input starts with a four-byte big-endian body length. The identity stage forwards the body unchanged. The encoder writes the body followed by four zero bytes. An empty body produces four zero bytes.

This example uses the output format of [Wallaroo's Multiworker Forwarding example](https://github.com/SeanTAllen/wallaroo/blob/2b985a3e756786139316c72ebcca342346546ba7/examples/pony/multi_worker_forwarding/multi_worker_forwarding.pony). The input and output records have the same size. The trailing zeros do not encode the length. A body can contain zeros, so a receiver needs the body sizes to separate records.

The sink accepts up to 1,048,576 bytes per result. The four trailing bytes leave room for a body of 1,048,572 bytes. A larger body that passes the input size check stops the worker with `output / record too large`.

Wallaroo requests 64 instances of each stage. This example runs on one or two workers on the same host. Fitzroy supplies the worker codec for `Array[U8] val`.

## Run two workers

Run `make build` at the project root. Use separate terminals for the receiver, workers and sender. Start the receiver with OpenBSD netcat and display the bytes in hexadecimal.

```sh
nc -l 127.0.0.1 9001 </dev/null | od -An -v -tx1
```

Each worker has 30 seconds to complete network setup. This includes the connection from the sender. Have all terminals ready before you start the worker that owns the sink.

```sh
build/release/multi_worker_forwarding 9001 listen 0
```

The worker prints `peer 127.0.0.1 PEER_PORT`. Replace `PEER_PORT` with that port to start the worker that owns the source.

```sh
build/release/multi_worker_forwarding 9001 connect PEER_PORT
```

The source worker prints `listening 127.0.0.1 PORT`. Replace `PORT` with that number. Send the three bodies `hi`, an empty body and `z`.

```sh
printf '\000\000\000\002hi\000\000\000\000\000\000\000\001z' | nc -N 127.0.0.1 PORT
```

The receiver shows 15 bytes. Both workers report `records 3` and exit.

```text
 68 69 00 00 00 00 00 00 00 00 7a 00 00 00 00
```

## Run one worker

Restart the receiver. Start one worker with the sink port alone. Repeat the sender command with the new listening port. The receiver gets the same bytes.

```sh
build/release/multi_worker_forwarding 9001
```
