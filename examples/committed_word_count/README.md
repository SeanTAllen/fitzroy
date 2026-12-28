# Committed Word Count

Count each word and commit each updated count to a Fitzroy receiver. Restart the three programs with two more frames. Check that the next `a` has count 3 and that the last frame advances the checkpoint without producing a result.

The [worker](committed_word_count.pony) uses the [Word Count](../word_count/) splitter, keyed counter, state codec and output codec. The input stream ID is `lines`. The output schema is `word-total/1`. Each result contains an eight-byte big-endian count followed by the word bytes. The splitter converts uppercase ASCII letters to lowercase. A word over 256 bytes stops the worker. See the [Word Count limits](../word_count/#limits).

## Provision the receiver and worker

Use three terminals in the repository root on one trusted host. Use a local filesystem that meets the [checkpoint requirements](../../README.md#checkpoints-and-recovery). Start with empty worker and receiver directories. Keep logs, input and redirected output outside them. Use direct paths without `..` components or symlinks. Run these commands in the first terminal.

```sh
corral fetch || exit 1
make build || exit 1
umask 077
mkdir counts || exit 1
mkdir counts/output counts/worker || exit 1
id=$(build/release/receiver init counts/output) || exit 1
(set -C; printf '%s\n' "$id" >counts/receiver.id) || exit 1
build/release/receiver read counts/output "$id" || exit 1
```

Verify that the snapshot shows the saved receiver ID, `unbound` and `end 0`. Then provision the worker.

```sh
lineage=$(build/release/committed_word_count init counts/worker "$id") || exit 1
(set -C; printf '%s\n' "$lineage" >counts/worker.id) || exit 1
printf 'A a\n!\n' >counts/input || exit 1
```

Keep durable copies of both IDs outside both directories before you start any run. Each ID contains 32 lowercase hexadecimal digits. The shell commands do not sync the files or directories. Never overwrite saved IDs. Worker initialization runs offline. If you give it a different valid receiver ID, it saves that ID. Use a fresh worker directory for a corrected job. Keep the original files.

## Commit two frames

In terminal one, start the receiver.

```sh
id=$(cat counts/receiver.id) || exit 1
build/release/receiver serve counts/output "$id" --port 0 --quota 4096
```

In terminal two, replace `RECEIVER_PORT` with the port from the receiver's `listening` line. The last argument sets the checkpoint interval to two input frames.

```sh
id=$(cat counts/receiver.id) || exit 1
lineage=$(cat counts/worker.id) || exit 1
build/release/committed_word_count run counts/worker "$id" "$lineage" RECEIVER_PORT 2
```

In terminal three, replace `INPUT_PORT` with the port from the worker's `listening` line. Start the sender promptly. The worker starts its 30-second setup timer before it prints that line. It prints `ready` after the sender connects.

```sh
build/release/replay_sender 127.0.0.1 INPUT_PORT counts/input lines
```

Check for exit status zero in all three terminals. The worker prints `records 2` and the receiver prints `confirmed`. The sender exits silently. Read the ledger in terminal one.

```sh
build/release/receiver read counts/output "$id" || exit 1
```

Expect this snapshot with your IDs in place of `ID` and `LINEAGE`. The first frame produces two results. The second frame contains only punctuation.

```text
snapshot 1 ID 2
binding LINEAGE 6c696e6573 776f72642d746f74616c2f31
interval 1 1 2 2
record 1 1 1 000000000000000161
record 2 1 2 000000000000000261
end 2
```

## Restart and append two frames

In terminal one, append complete lines. Keep the earlier frames unchanged.

```sh
printf 'a b\n!\n' >>counts/input || exit 1
build/release/receiver serve counts/output "$id" --port 0 --quota 4096
```

In terminal two, use the new receiver announcement and change the interval to one frame.

```sh
build/release/committed_word_count run counts/worker "$id" "$lineage" RECEIVER_PORT 1
```

In terminal three, use the new worker announcement.

```sh
build/release/replay_sender 127.0.0.1 INPUT_PORT counts/input lines
```

Check all three exit statuses again. Expect `records 4` and `confirmed`. Read the ledger in terminal one.

```sh
build/release/receiver read counts/output "$id" || exit 1
```

The snapshot now includes three checkpoints. The third frame adds one to the saved count for `a` and starts a count for `b`. The fourth frame has its own interval with zero results.

```text
snapshot 1 ID 4
binding LINEAGE 6c696e6573 776f72642d746f74616c2f31
interval 1 1 2 2
record 1 1 1 000000000000000161
record 2 1 2 000000000000000261
interval 2 2 3 2
record 1 3 1 000000000000000361
record 2 3 2 000000000000000162
interval 2 3 4 0
end 4
```

## Handle failures

Check stderr and the exit status of each process. If the worker fails before it connects, stop the unused receiver and wait for it to exit. If initialization fails, you can repeat it with the same arguments before any launch attempt. A retry returns the same published lineage. After any launch attempt, use `run` with the saved lineage. Even a failed worker launch can reserve an epoch or leave temporary files. Extra launches can change the epoch numbers in the snapshots.

For a process crash, stop any remaining processes. Restart the receiver, worker and sender with the same directories, IDs and input. The worker resolves outstanding output before it listens. The sender resumes from the worker's saved position. A failed run can have committed results. Read the [receiver snapshot](../receiver/#interpret-a-snapshot) through its final `end` line and check the exit status. A later snapshot repeats earlier results.

The 4096-byte quota covers these short intervals. Longer input can require a larger [receiver quota](../receiver/#serve-one-connection). This example assumes trusted processes and intact local files. The guarantee covers committed records in the ledger. It does not cover host failure, storage loss or external effects of computations.
