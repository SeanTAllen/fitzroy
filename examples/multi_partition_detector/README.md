# Multi-Partition Detector

Send numbered messages for several keys. The detector checks that each sequence starts at one and increases by one. Each result shows the last four numbers for that key, with zeros on the left until the fourth message. A gap, duplicate or overflow stops the job. The detector also stops if a reading reaches a history for a different key.

This example follows [Wallaroo's Multi-Partition Detector](https://github.com/SeanTAllen/wallaroo/tree/2b985a3e756786139316c72ebcca342346546ba7/testing/correctness/apps/multi_partition_detector) at its default depth of one. It runs on one or two workers. Plain TCP starts with empty sequences. Use [checkpoints](#resume-after-a-checkpoint) to restore them after a restart.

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

## Resume after a checkpoint

The checkpoint stores each key, its four numbers and the number of completed input frames. After a crash, the raw TCP receiver can miss a result or receive it twice. A repeated result can have a different timestamp.

Start the Python receiver again. In the worker terminal, create a private directory for the checkpoint and a separate file for the input. Keep this terminal open for the second run.

```sh
DIR=$(mktemp -d)
INPUT=$(mktemp)
python3 - "$INPUT" <<'PY'
import struct, sys
with open(sys.argv[1], 'wb') as output:
    for n in range(1, 11):
        for key in (b'a', b'b'):
            output.write(struct.pack('>IQc', 9, n, key))
PY
echo "$INPUT"
build/release/multi_partition_detector 9001 checkpoint "$DIR" 6 readings
```

In the sender terminal, replace FILE with the path that the worker terminal printed. Replace PORT with the listening port. The [replay sender](../replay_sender/#length-prefixed-input) uses the lengths in the file to separate messages. This keeps the byte for sequence number 10 inside its message.

```sh
build/release/replay_sender 127.0.0.1 PORT FILE readings u32-be
```

Check that the worker prints `records 20`. The receiver prints 20 rows. Both histories end with `[7, 8, 9, 10]`. The worker saves checkpoints after frames 6, 12 and 18. When input ends, it saves a final checkpoint at frame 20.

Start the receiver again. In the worker terminal, append one reading and restart with the same directory.

```sh
python3 - "$INPUT" <<'PY'
import struct, sys
with open(sys.argv[1], 'ab') as output:
    output.write(struct.pack('>IQc', 9, 11, b'a'))
PY
build/release/multi_partition_detector 9001 checkpoint "$DIR" 6 readings
```

Run the same sender command with the new port. The worker prints `records 21`. The receiver prints one row.

```text
a [8, 9, 10, 11]
```

For [two workers](../../#recover-with-two-workers), give each worker its own fresh checkpoint directory. Add `listen 0` or `connect PEER_PORT` after the stream ID. Send the input to the connecting worker. On restart, use each worker's original directory and keep the same stream ID and earlier input frames.
