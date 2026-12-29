# Replay Sender

Send lines or length-prefixed frames from a file to a Fitzroy recoverable worker over the MessagePack replay protocol v1.

Run `make build` at the project root. Start the raw TCP receiver, a recoverable `word_count` worker and the sender in three terminals.

```sh
nc -l 127.0.0.1 9001 </dev/null
```

In the second terminal, create a private checkpoint directory and start the worker.

```sh
CKPT_DIR=$(mktemp -d)
build/release/word_count 9001 checkpoint "$CKPT_DIR" 2 demo-stream
```

The worker prints `listening 127.0.0.1 PORT`. In the third terminal, create the input file. Replace `PORT` with that number and run the sender.

```sh
INPUT=$(mktemp)
printf 'blue red\nblue\n' > "$INPUT"
build/release/replay_sender 127.0.0.1 PORT "$INPUT" demo-stream
```

The sender waits for `RESUME(last_completed, stream_id)` from Fitzroy and checks that `stream_id` matches `demo-stream`. It then sends `DATA` frames starting at `last_completed + 1` while validating each `CHECKPOINTED(pos)` acknowledgment concurrently. After the last frame, it sends `END(total_frames)` and waits for Fitzroy to close the connection.

The replay connection runs over unencrypted, unauthenticated TCP. Use a trusted host and trusted network.

## Line input

Each `\n` ends one frame without including `\n` in the payload. A final `\n` ends the last frame without adding a trailing empty frame. A nonempty final line without `\n` is also a frame. An empty file produces zero frames (`END(0)`). Carriage returns (`\r`) stay in the payload. Any frame larger than 1 MiB stops the sender before connecting.

For [Committed Word Count](../committed_word_count/), use the stream ID `lines` and keep the input file outside the receiver directory and all worker directories. Preserve the bytes of every earlier frame. Add new frames between runs only. If the file ends with an unterminated line, add its missing `\n` before you append more data. Otherwise you change a frame the worker may already have processed.

## Length-prefixed input

Use `u32-be` for binary messages or text that contains newlines. Each four-byte big-endian unsigned length counts the bytes that follow it. For a zero length, the sender sends one empty `DATA` frame. For an empty file, it sends only `END(0)`. The sender loads the whole file before it connects. It rejects a partial header, a partial body or a length greater than 1 MiB.

Start the receiver and worker as above with a fresh checkpoint directory. In the sender terminal, replace `PORT` with the worker's listening port. Send two frames. The first contains a newline.

```sh
INPUT=$(mktemp)
printf '\000\000\000\010blue\nred\000\000\000\004blue' > "$INPUT"
build/release/replay_sender 127.0.0.1 PORT "$INPUT" demo-stream u32-be
```

Word Count prints `records 2`. The receiver gets three lines.

```text
blue, 1
red, 1
blue, 2
```

Keep the same format and stream ID on restart. The worker resumes by frame number. For Word Count, preserve every earlier frame when you append new messages between runs. For [sliding windows](../../#replayable-sliding-windows) and [count windows](../../#count-windows), keep the same final frame for the stream ID.

## Error handling

* If `stream_id` in `RESUME` does not match the configured stream ID, the sender closes the connection and exits with status 1.
* If `last_completed` exceeds the number of frames in the file, the sender replies with `UNAVAILABLE(1)` and exits with status 1.
* If Fitzroy closes the connection before confirming the final frame, the sender exits with status 1.
