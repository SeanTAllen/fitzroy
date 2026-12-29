# Word Count

Send a frame with two lines of text. The worker emits the new total for each word in order. Repeated words in one frame and in later frames use the same counter.

Run `make build` at the project root. Use three terminals and OpenBSD netcat. Start the raw TCP receiver in the first terminal.

```sh
nc -l 127.0.0.1 9001 </dev/null
```

In the second terminal, start the worker.

```sh
build/release/word_count 9001
```

The worker prints `listening 127.0.0.1 PORT`. In the third terminal, replace `PORT` with that number. Connect within 30 seconds of starting the worker.

```sh
printf '\000\000\000\016Blue,,blue\nRED' | nc -N 127.0.0.1 PORT
```

The four-byte big-endian length specifies 14 bytes. The worker reports `records 1` because the sender sent one frame. The receiver gets three lines.

```text
blue, 1
blue, 2
red, 1
```

## Run with two workers

Start the raw TCP receiver again. In a second terminal, start the worker that connects to the receiver.

```sh
build/release/word_count 9001 listen 0
```

It prints `peer 127.0.0.1 PORT`. Use that port for `PEER_PORT` in the third terminal. Keep the same receiver port in both commands.

```sh
build/release/word_count 9001 connect PEER_PORT
```

The second worker prints `listening 127.0.0.1 PORT`. In a fourth terminal, use this input port with the same `printf` command as above. Complete these steps within 30 seconds of starting the first worker.

The second worker decodes the frame. The first splits the text, updates the counters and sends the results. The receiver gets the same three lines. Check that both processes exit successfully and print `records 1`.

Both copies use `word-count/1` as the application revision. If you change how the program interprets input, change the revision in both copies. The worker connection uses plaintext TCP on loopback. Use a trusted host.

## Count distinct words

Start the receiver again. Add `status 0` to the plain TCP command to request a status port. You can also add this option after `listen PORT` or `connect PORT` when you run two workers.

```sh
build/release/word_count 9001 status 0
```

The worker prints a `status` line before the `listening` line. Use the listening port for `PORT` in the sender terminal. Keep the connection open after sending the frame.

```sh
{ printf '\000\000\000\016Blue,,blue\nRED'; cat; } | nc -N 127.0.0.1 PORT
```

Wait for the receiver to print `red, 1`. In another terminal, use the port from the `status` line for `STATUS_PORT`.

```sh
printf '\000\000\000\002\000\025' | nc -N -w 6 127.0.0.1 STATUS_PORT | tail -c +7
```

The reply body is `{"2":2}`. Stage 2 holds two keys, `blue` and `red`. The second occurrence of `blue` updates the existing counter. With two workers, the listener holds both keys and the connector returns `{}`.

Press Ctrl-D in the sender terminal to finish. The worker prints `records 1`.

## Run with checkpoints and recovery

Create a private, non-symlink checkpoint directory and an input file with one frame per line. Start the raw TCP receiver in the first terminal, then start the recoverable worker in the second terminal.

```sh
CKPT_DIR=$(mktemp -d)
printf 'Blue,,blue\nRED\n' > "$CKPT_DIR/input.txt"
build/release/word_count 9001 checkpoint "$CKPT_DIR" 1 demo-stream
```

The worker prints `listening 127.0.0.1 PORT`. In the third terminal, run the [replay sender](../replay_sender/README.md) with that port, the same `CKPT_DIR` input file and the same stream ID.

```sh
build/release/replay_sender 127.0.0.1 PORT "$CKPT_DIR/input.txt" demo-stream
```

The worker saves a checkpoint after every `1` completed frame (the fourth argument, `EVERY_FRAMES`) and saves a final checkpoint on a clean end of stream when unsaved frames remain. On each checkpoint, the worker serializes all word counters and syncs disk while input pauses. Use a larger `EVERY_FRAMES` value for larger runs. If the worker stops after a checkpoint, restart it with the same checkpoint directory and stream ID. It restores the saved word counters and input position, sends `RESUME` with that position and stream ID, and continues from the next frame.

Checkpoints are unencrypted mode `0600` files with an unkeyed SHA-256 digest for corruption detection. The replay connection uses plaintext TCP on loopback. Use a trusted host.

## Recover with two workers

Start the raw TCP receiver again. Use a different private directory for each worker. In the second terminal, start the sink worker.

```sh
SINK_DIR=$(mktemp -d)
build/release/word_count 9001 checkpoint "$SINK_DIR" 2 demo-stream listen 0
```

In the third terminal, replace `PEER_PORT` with the number from the `peer` line.

```sh
SOURCE_DIR=$(mktemp -d)
build/release/word_count 9001 checkpoint "$SOURCE_DIR" 2 demo-stream connect PEER_PORT
```

Use the same sink port, checkpoint interval and stream ID in both commands. In the fourth terminal, replace `PORT` with the number from the source worker's `listening` line.

```sh
INPUT=$(mktemp)
printf 'Blue,,blue\nRED\nblue\n' > "$INPUT"
build/release/replay_sender 127.0.0.1 PORT "$INPUT" demo-stream
```

The receiver gets the three lines from the first example and then `blue, 3`. The workers checkpoint after frame two and again at the end of frame three. Both print `records 3` on success.

Restart the receiver and both workers. Keep each directory with its original role. Use the new peer and input ports. Send the same file with the same stream ID. The source worker sends `RESUME(3, demo-stream)` for the three completed frames. The sender sends only `END(3)`. Both workers print `records 3` again. The receiver gets no more words.

## What counts as a word

`Split` treats ASCII punctuation and whitespace as separators. It skips empty words and converts ASCII uppercase letters to lowercase. It preserves all other bytes, including NUL and bytes outside ASCII. A passage without ASCII separators forms one word. This rule does not implement Unicode word boundaries.

Each output contains the word bytes, a comma, a space, the decimal total and a line feed. A frame that contains only separators produces no output. A word ends at the frame boundary even if the next frame starts with a letter.

## Limits

The worker accepts up to 1 MiB of text per frame, excluding the four-byte length header in plain mode or the MessagePack framing in checkpoint mode. Even with one-byte words and one-byte separators, a frame can produce at most 524,288 words.

This example accepts up to 256 bytes per word and 1,000,000 distinct words, including words restored from a checkpoint. It copies each word into a compact string so one key cannot keep a whole frame in memory. The stage stores up to 256 MB of key bytes, plus the table, counters and allocation overhead.

A word over the length limit, a new word beyond capacity or a count over the U64 maximum stops the run. The receiver can already have earlier results from the same frame.

## Worker codec

The application registers `WordTotalWire` for `WordTotal`. Fitzroy supplies a codec for the strings that enter and leave `Split`.

`WordTotalWire` returns two buffers. The first contains the count as an eight-byte big-endian integer. The second holds the original word bytes. Local and checkpointed single-worker runs ignore the registration. A two-worker run checks it even when the `WordTotal` values stay on one worker. The TCP receiver still gets the text format shown above.

## State codec

The application attaches `WordCounts` to the keyed stage through the optional `state_codec` argument on `KeyedPipeline.to`. `WordCounts` encodes a read-only view of `WordState` as an eight-byte big-endian count and decodes exactly eight bytes into a fresh `WordState`. Recoverable runs call `WordCounts` to save and restore checkpoints. Runs without checkpoints do not call `WordCounts`.
