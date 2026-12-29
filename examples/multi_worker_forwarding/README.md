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

## Query the workers

Restart the receiver. Repeat the two-worker run with `status 0` at the end of each worker command. Each worker prints a separate `status 127.0.0.1 STATUS_PORT` line before the usual address. Keep the listener and connector status ports separate.

```sh
build/release/multi_worker_forwarding 9001 listen 0 status 0
```

```sh
build/release/multi_worker_forwarding 9001 connect PEER_PORT status 0
```

Connect the sender to the connector's `listening` port within 30 seconds. Leave this terminal open without typing any data.

```sh
nc -N 127.0.0.1 PORT
```

After the connector prints `ready`, use another terminal to query each status port. The first six bytes of the reply give the length and message ID. Show the reply with OpenBSD netcat and `od`.

```sh
printf '\000\000\000\002\000\011' | nc -N -w 6 127.0.0.1 STATUS_PORT | od -An -v -tx1
```

A reply of `00 00 00 02 00 0b` means the worker has yet to start processing. Repeat the query. An empty reply gives no status. For a complete reply with ID `00 0a`, you can read the JSON body by skipping the first six bytes of a new response.

```sh
printf '\000\000\000\002\000\011' | nc -N -w 6 127.0.0.1 STATUS_PORT | tail -c +7
```

Both workers report the same membership while they process input.

```json
{"processing_messages":true,"worker_names":["initializer","worker1"],"worker_count":2}
```

The listener is `initializer`. The connector is `worker1`. Each reports its own [processing state](../../README.md#query-cluster-status).

To see which worker owns the input, send the source ID query to each status port.

```sh
printf '\000\000\000\002\000\016' | nc -N -w 6 127.0.0.1 STATUS_PORT | tail -c +7
```

The listener returns `{"source_ids":[]}`. The connector returns the ID for slot zero of the source named `Input`.

```json
{"source_ids":["36495755345162841133819368395580604978"]}
```

To locate the identity stage, query each worker for its stateless partitions.

```sh
printf '\000\000\000\002\000\023' | nc -N -w 6 127.0.0.1 STATUS_PORT | tail -c +7
```

The listener returns `{"1":{"initializer":["1"]}}`. The first `"1"` identifies the stage. The array lists the ID of its only step. To count the steps for each stateless stage, use the count query.

```sh
printf '\000\000\000\002\000\027' | nc -N -w 6 127.0.0.1 STATUS_PORT | tail -c +7
```

The listener returns `{"1":{"initializer":1}}`. The connector sends the decoded input to the listener before the identity stage runs. The connector returns `{}` for both stateless partition queries.

To include stateful stages, use these requests for IDs and counts.

```sh
printf '\000\000\000\002\000\007' | nc -N -w 6 127.0.0.1 STATUS_PORT | tail -c +7
```

```sh
printf '\000\000\000\002\000\014' | nc -N -w 6 127.0.0.1 STATUS_PORT | tail -c +7
```

Each reply puts the previous result in `stateless_partitions`. This job has no stateful stages, so both workers return an empty `state_partitions` object. For example, the listener returns these counts.

```json
{"state_partitions":{},"stateless_partitions":{"1":{"initializer":1}}}
```

Press Ctrl-D in the sender terminal to finish. Both workers report `records 0` and exit.
