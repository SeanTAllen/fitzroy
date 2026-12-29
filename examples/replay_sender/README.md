# Replay Sender

Send newline-delimited frames from a file to a Fitzroy recoverable worker over the MessagePack replay protocol v1.

Run `make build` at the project root. Start the raw TCP receiver, a recoverable `word_count` worker and the sender in three terminals.

```sh
nc -l 127.0.0.1 9001 </dev/null
```

Create a private checkpoint directory and a sample input file, then start the worker.

```sh
CKPT_DIR=$(mktemp -d)
printf 'blue red\nblue\n' > "$CKPT_DIR/input.txt"
build/release/word_count 9001 checkpoint "$CKPT_DIR" 2 demo-stream
```

The worker prints `listening 127.0.0.1 PORT`. Replace `PORT` with that number and run the sender.

```sh
build/release/replay_sender 127.0.0.1 PORT "$CKPT_DIR/input.txt" demo-stream
```

The sender waits for `RESUME(last_completed, stream_id)` from Fitzroy and checks that `stream_id` matches `demo-stream`. It then sends `DATA` frames starting at `last_completed + 1` while validating each `CHECKPOINTED(pos)` acknowledgment concurrently. After the last frame, it sends `END(total_frames)` and waits for Fitzroy to close the connection.

The replay connection runs over unencrypted, unauthenticated TCP. Use a trusted host and trusted network.

## Input format

Each `\n` ends one frame without including `\n` in the payload. A final `\n` ends the last frame without adding a trailing empty frame. A nonempty final line without `\n` is also a frame. An empty file produces zero frames (`END(0)`). Carriage returns (`\r`) stay in the payload. Any frame larger than 1 MiB stops the sender before connecting.

For [Committed Word Count](../committed_word_count/), use the stream ID `lines` and keep the input file outside the receiver directory and all worker directories. Preserve the bytes of every earlier frame. Add new frames between runs only. If the file ends with an unterminated line, add its missing `\n` before you append more data. Otherwise you change a frame the worker may already have processed.

## Error handling

* If `stream_id` in `RESUME` does not match the configured stream ID, the sender closes the connection and exits with status 1.
* If `last_completed` exceeds the number of frames in the file, the sender replies with `UNAVAILABLE(1)` and exits with status 1.
* If Fitzroy closes the connection before confirming the final frame, the sender exits with status 1.
