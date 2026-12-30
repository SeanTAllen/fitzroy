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

Use a private checkpoint directory that is not a symlink. Start the raw TCP receiver in the first terminal, then start the recoverable worker in the second terminal.

```sh
CKPT_DIR=$(mktemp -d)
build/release/word_count 9001 checkpoint "$CKPT_DIR" 1 demo-stream
```

The worker prints `listening 127.0.0.1 PORT`. In the third terminal, create an input file outside the checkpoint directory. Run the [replay sender](../replay_sender/README.md) with that port and the same stream ID. Keep both terminals open for the restart.

```sh
INPUT=$(mktemp)
printf 'Blue,,blue\nRED\n' > "$INPUT"
build/release/replay_sender 127.0.0.1 PORT "$INPUT" demo-stream
```

The worker saves a checkpoint after every `1` completed frame (the fourth argument, `EVERY_FRAMES`) and saves a final checkpoint on a clean end of stream when unsaved frames remain. On each checkpoint, the worker serializes all word counters and syncs disk while input pauses. Use a larger `EVERY_FRAMES` value for larger runs. If the worker stops after a checkpoint, restart it with the same checkpoint directory and stream ID. It restores the saved word counters and input position, sends `RESUME` with that position and stream ID, and continues from the next frame.

Checkpoints are unencrypted mode `0600` files with an unkeyed SHA-256 digest for corruption detection. The replay connection uses plaintext TCP on loopback. Use a trusted host.

## Verify a stopped copy

After the worker prints `records 2` and exits successfully, use the worker terminal to save a copy. Keep the original input in the sender terminal.

```sh
SAVED=$(mktemp -d) &&
cp "$CKPT_DIR/lock" "$CKPT_DIR/current" "$SAVED/" &&
build/release/word_count verify "$CKPT_DIR" demo-stream &&
build/release/word_count verify "$SAVED" demo-stream
```

Check that both commands exit successfully. Both lines must start with `checkpoint 2 no-marker` and end with the same digest. Word Count has no windows, so it saves no final window marker. Verification uses the application codecs and opens no sockets.

Restart the receiver. In the worker terminal, start the original worker again. Add `status 0` to count the distinct words restored from the checkpoint.

```sh
build/release/word_count 9001 checkpoint "$CKPT_DIR" 1 demo-stream status 0
```

In the sender terminal, replace `STATUS_PORT` with the number from the `status` line. Run the query and start the sender promptly. The 30-second startup deadline includes the time to connect to the sink and open the input listener.

```sh
build/release/external_sender --json --external 127.0.0.1:STATUS_PORT --type state-entity-count-query
```

The reply `{"2":2}` shows that stage 2 holds both keys before the sender connects. Append one frame. Use the new listening port for `PORT`.

```sh
printf 'blue\n' >> "$INPUT"
build/release/replay_sender 127.0.0.1 PORT "$INPUT" demo-stream
```

The receiver prints only `blue, 3`. After the worker prints `records 3` and exits successfully, restart the receiver. In the worker terminal, move the original directory aside. Start a replacement from a working copy of the saved files.

```sh
WORK=$(mktemp -d) &&
OLD=$(mktemp -d) &&
mv "$CKPT_DIR" "$OLD/original" &&
cp "$SAVED/lock" "$SAVED/current" "$WORK/" &&
build/release/word_count verify "$WORK" demo-stream &&
build/release/word_count 9001 checkpoint "$WORK" 1 demo-stream
```

Check that the verification line matches the saved copy. Run the sender again with the new port and the same three-frame file. Do not append another frame. The receiver prints `blue, 3` again. The replacement restores the count of two and requests input after frame two. Raw TCP can repeat output.

Keep the complete input file with its original frame numbers. The sender treats a file that ends at the saved position as complete. Neither the sender nor the verifier can detect a missing tail in that file. If the next frame exists but the sender cannot supply it, the sender must reply with `UNAVAILABLE`.

This exercise uses local storage. For this manual copy, stop the writer and keep it stopped during the copy. Keep the previous backup until the storage system confirms the new copy is durable. Retain input for the oldest copy you might need even if the running worker acknowledges later frames. Prevent the old worker from restarting before you start the replacement.

## Archive a checkpoint from a running worker

Use this procedure on a separate backup host. It copies the latest visible checkpoint from a single worker with a raw TCP sink. The worker can continue to process input. You can miss intermediate checkpoints. You can also copy an image before the worker acknowledges it. Each poll transfers the entire image, even if the image has not changed.

Use a trusted Linux host with Bash, GNU coreutils, flock and the same Word Count executable as the worker. Test the executable on both hosts. By default, `ponyc` can use instructions specific to the build host. For two x86-64 hosts with different CPUs, build with `--cpu=x86-64`. The backup host needs read access to the worker directory over SSH. Give only the backup operator write access to the archive. Use a local filesystem with atomic rename, directory sync and file locks. Keep the archive and the complete input on storage that survives loss of the worker. A worker acknowledgment gives no information about the backup.

### Prepare the archive

Use a new private directory for each application, stream and source history. This example uses stream ID `demo-stream`. Create the directory under an existing durable parent. Stop if any command fails.

```sh
umask 077
archive=/srv/word-backup
mkdir "$archive" &&
  touch "$archive/archive.id" &&
  sync "$archive/archive.id" "$archive" /srv
```

The empty `archive.id` prevents a worker or receiver from using the archive root. Each generation inside the archive has the layout of a worker directory. Never start a worker in a generation. It would replace the saved image. Use fresh private files for staging and recovery. Never use hard links to other files. Keep each published generation unchanged.

### Take one copy

Adapt the fixed host name and paths for your installation. Before scheduling transfers, check that the source directory belongs to one raw worker. It must contain only `lock`, `current` and an optional `pending`. Keep it dedicated to that worker. Confirm the SSH host identity before scheduling the command. Configure a timer on the backup host to run this Bash script. Set a deadline for the entire job, including `dd` and the archive command. Configure the service manager to terminate the entire service control group on timeout. Include nested process groups such as the one that `timeout` creates for SSH. Have the manager wait for all local processes to exit and reap them before retrying. Allow time for the largest image. Keep the instance lock and logs outside the archive.

```sh
#!/usr/bin/env bash
set -euo pipefail
umask 077
archive=/srv/word-backup
exec 9>/srv/word-backup.lock
flock -n 9
stage=$(mktemp -d "$archive/.incoming.XXXXXXXX")
timeout 300 ssh -T -o BatchMode=yes worker-a '
  cd /srv/word-worker &&
  test -f lock && test ! -L lock &&
  test -f current && test ! -L current &&
  timeout 240 flock -n /srv/word-reader.lock cat current
' 9>&- | dd of="$stage/current" bs=65536 conv=fsync status=none
touch "$stage/lock"
/opt/word_count archive "$archive" "${stage##*/}" demo-stream
if test -d "$stage"; then
  unlink "$stage/current"
  unlink "$stage/lock"
  rmdir "$stage"
fi
```

The reader opens `current` once. A later rename leaves that file open until the reader exits. Provide space on the worker for three images at once. The reader can hold an old image while the worker has both `current` and `pending`. The remote lock serializes readers even if a local timeout disconnects SSH. Give the reader access to a dedicated lock outside the worker directory.

The script checks the status of both transfer commands before publication. The publisher locks the archive, verifies the latest generation and the incoming image with the application codecs, and syncs the files and directories. It publishes by rename. With a successful exit, `saved POSITION MARKER DIGEST` identifies a new generation. The line `unchanged POSITION MARKER DIGEST` confirms the same image again. Track the time of the last successful check separately from the time of the last change. Neither tells you how far the backup trails the worker.

The publisher keeps all generations. Each run scans the archive in batches of 64 names and stores one position in memory for each generation without a final marker. Monitor free space and memory. A failed command can leave a directory with the prefix `.incoming.`. Ignore those directories during recovery. Stop the timer and wait for the last run to finish before you clean up failed transfers. A failure after rename can leave a visible generation even if the directory sync failed.

### Restore a generation

Stop the timer. Close the transfer connection and wait for every transfer and publication process on the backup host to exit. The remote reader has no access to the archive. Stop the original worker and prevent it from restarting. If you cannot reach it, isolate it from all inputs and sinks before continuing. Use a generation from a successful run. Its name is `checkpoint-POSITION-n-DIGEST` for `no-marker` or `checkpoint-POSITION-f-DIGEST` for `finalized`. Compare positions as numbers. At the same position the final flush comes last. Word Count always uses `n`.

If storage reports an error, protect the last confirmed copy and investigate the failure. Replace failed storage. Only reconfirm a publication on healthy storage. If you lost the publication result, copy the visible latest generation to a fresh staging directory with the same transfer checks. Run the archive command on that stage. Require a successful `unchanged` result with the same identity. If you cannot confirm it, use a previous confirmed generation.

Verify the selected generation. Copy its two files into a fresh private working directory on the replacement host. Sync the files, the directory and its parent. Run `word_count verify` on the working copy. Check both verification lines against the selected position, marker and digest before starting the worker. Start the raw TCP receiver. Start the replacement worker with the working directory and the original stream ID. Run `replay_sender` with the new port, the same stream ID, the original framing mode and the complete unchanged input from frame one. If the original sender used `u32-be`, use it again. The replacement requests frames after the saved position. Raw TCP output can be lost or repeated. Before the first successful backup, recovery requires all input from frame one.

Keep the old archive while you start a new archive for the replacement. Take a copy immediately. If the replacement receives no new input, it may never write another checkpoint.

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

Restart the receiver and both workers. Keep each directory with its original role. Use the new peer port. Add `status 0` after `listen 0` and after `connect PEER_PORT`. Each worker prints its own status port before the address for data.

Wait for the source worker to print `listening`. The workers must agree on recovery before they can report restored keys. Replace `SINK_STATUS` and `SOURCE_STATUS` with the two status ports. Run both queries and start the sender within the startup deadline.

```sh
build/release/external_sender --json --external 127.0.0.1:SINK_STATUS --type state-entity-count-query
build/release/external_sender --json --external 127.0.0.1:SOURCE_STATUS --type state-entity-count-query
```

The sink worker reports `{"2":2}` for the two distinct words. The source worker reports `{}` because it owns no word counters.

Send the same file with the same stream ID to the new input port. The source worker sends `RESUME(3, demo-stream)` for the three completed frames. The sender sends only `END(3)`. Both workers print `records 3` again. The receiver gets no more words.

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
