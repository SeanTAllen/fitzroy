# Multi-Partition Detector

Send numbered messages for several keys. The detector checks that each sequence starts at one and increases by one. Each result shows the last four numbers for that key, with zeros on the left until the fourth message. A gap, duplicate or overflow stops the job. The detector also stops if a reading reaches a history for a different key.

This example follows [Wallaroo's Multi-Partition Detector](https://github.com/SeanTAllen/wallaroo/tree/2b985a3e756786139316c72ebcca342346546ba7/testing/correctness/apps/multi_partition_detector) at its default depth of one. It uses plain TCP on one or two workers. The workers keep the state in memory. Restarting the job clears the sequences.

## Run the detector

Run `make build` at the project root. Prepare three terminals. The worker allows 30 seconds for network setup, including the sender connection.

In the first terminal, start the receiver with Python 3.8 or later. It prints each frame as it arrives and exits when the worker closes the connection.

```sh
python3 - <<'PY'
import json, socket, struct
with socket.socket() as server:
    server.bind(('127.0.0.1', 9001))
    server.listen()
    with server.accept()[0] as conn, conn.makefile('rb') as stream:
        while header := stream.read(4):
            size, = struct.unpack('>I', header)
            row = json.loads(stream.read(size))
            print(row['key'], row['value'])
PY
```

In the second terminal, start the worker.

```sh
build/release/multi_partition_detector 9001
```

In the third terminal, replace PORT with the number on the listening line. Send two messages for a and one for b.

```sh
python3 - <<'PY'
import socket, struct
with socket.create_connection(('127.0.0.1', PORT)) as conn:
    for key, number in [(b'a', 1), (b'b', 1), (b'a', 2)]:
        conn.sendall(struct.pack('>IQ', 8 + len(key), number) + key)
PY
```

The receiver prints the three histories in input order.

```text
a [0, 0, 0, 1]
b [0, 0, 0, 1]
a [0, 0, 1, 2]
```

To run two workers, start the receiver again. Run these commands in separate terminals. Replace PEER_PORT with the port from the first worker's peer line.

```sh
build/release/multi_partition_detector 9001 listen 0
build/release/multi_partition_detector 9001 connect PEER_PORT
```

Run the sender with the second worker's listening port. Each worker prints `records 3` on success.

## Message format

Each frame starts with a four-byte big-endian body length. An input body starts with an eight-byte big-endian unsigned sequence number. The rest of the body holds a UTF-8 key of 1 to 256 bytes. The detector tracks up to one million distinct keys.

Each output body contains a JSON object. The trace identifies both computations. The timestamp comes from `Time.nanos()` when the window updates.

```json
{"key": "a", "value": [0,0,1,2], "trace": ".TraceID-1.TraceWindow-1", "ts": "123456789"}
```
