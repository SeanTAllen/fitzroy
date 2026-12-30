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

In terminal two, use the new receiver announcement and change the interval to one frame. Add `status 0` to open a status listener on an available port. You can omit these two arguments to skip the query.

```sh
build/release/committed_word_count run counts/worker "$id" "$lineage" RECEIVER_PORT 1 status 0
```

Wait for the worker to print `listening`. In terminal three, use the port from the earlier `status` line for `STATUS_PORT`. Run the query and start the sender within 30 seconds.

```sh
build/release/external_sender --json --external 127.0.0.1:STATUS_PORT --type state-entity-count-query
```

Expect `{"2":1}`. Stage 2 restored one key, `a`. During processing the count includes changes since the last commit. Use the ledger to check which results the receiver committed.

Use the port from the new `listening` line for `INPUT_PORT`.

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

## Commit with two workers

Use four terminals in the repository root on one trusted host. Build as above. Start a separate job in terminal one. Keep all three directories for the next run.

```sh
umask 077
mkdir paired || exit 1
mkdir paired/output paired/left paired/right || exit 1
id=$(build/release/receiver init paired/output) || exit 1
(set -C; printf '%s\n' "$id" >paired/receiver.id) || exit 1
build/release/receiver read paired/output "$id" || exit 1
```

Verify the ID, `unbound` and `end 0`. Provision the connector on the left and the listener on the right. The listener adopts the cluster ID the connector generates. The connector sends each input line to the listener before the splitter runs. Fitzroy checks every possible transfer point, including the stream of word totals. The application registers `WordTotalWire` with `with_codec` for that stream.

```sh
cluster=$(build/release/committed_word_count init-connector paired/left "$id") || exit 1
(set -C; printf '%s\n' "$cluster" >paired/cluster.id) || exit 1
saved=$(build/release/committed_word_count init-listener paired/right "$id" "$cluster") || exit 1
test "$saved" = "$cluster" || exit 1
printf 'A a\n!\n' >paired/input || exit 1
```

In terminal one, start the receiver.

```sh
id=$(cat paired/receiver.id) || exit 1
build/release/receiver serve paired/output "$id" --port 0 --quota 4096
```

In terminal two, replace `RECEIVER_PORT` with the port the receiver prints. Use zero for an available peer port. Add `status 0` to open a separate port for queries. You can enable queries on either worker or both.

```sh
id=$(cat paired/receiver.id) || exit 1
cluster=$(cat paired/cluster.id) || exit 1
build/release/committed_word_count listen paired/right "$id" "$cluster" RECEIVER_PORT 2 0 status 0
```

Prepare the query and sender commands in terminal four before you start the connector. The connector starts a 30-second input setup timer before it prints `listening`. When you see that line, run the query first. Then start the sender before the timer expires.

In terminal three, use the same receiver port. Replace `PEER_PORT` with the port from the listener's `peer` line.

```sh
id=$(cat paired/receiver.id) || exit 1
cluster=$(cat paired/cluster.id) || exit 1
build/release/committed_word_count connect paired/left "$id" "$cluster" RECEIVER_PORT 2 PEER_PORT
```

In terminal four, wait for the connector to print `listening`. Replace `STATUS_PORT` with the port from the listener's `status` line. Check the number of distinct words on the listener.

```sh
build/release/external_sender --json --external 127.0.0.1:STATUS_PORT --type state-entity-count-query
```

Expect `{"2":0}` on the first run. The listener owns the word counts at stage 2. If you add `status 0` after `PEER_PORT` on the connector, the same query there returns `{}`.

Replace `INPUT_PORT` with the port from the connector's `listening` line.

```sh
build/release/replay_sender 127.0.0.1 INPUT_PORT paired/input lines
```

Check that all four processes exit with status zero. The connector prints `ready` and both workers print `records 2`. The receiver prints `confirmed`. In terminal one, check that frame 1 produced two rows and that the snapshot ends with `end 2`. Append two frames.

```sh
build/release/receiver read paired/output "$id" || exit 1
printf 'a b\n!\n' >>paired/input || exit 1
```

Repeat the four launch commands with the new ports. Change the interval from 2 to 1 on both workers. Before you start the sender, check that the listener reports `{"2":1}` for the restored word `a`. Both workers print `records 4`. Read the snapshot again. Its binding contains the cluster ID. Check the four results against the single-worker example. Frame 3 adds `a` with count 3 and `b` with count 1. Frame 4 produces no rows. Repeat without appending any input. Both workers still report 4 and the snapshot stays the same.

If launch fails before the connector dials, the listener can wait indefinitely. Stop and reap all remaining processes. Keep the receiver ID, cluster ID, original input and all three directories. Retry initialization only before the first launch attempt. After that, restart with `serve`, `listen`, `connect` and the sender.

## Handle failures

Check stderr and the exit status of each process. For a pair, follow the restart instructions under [Commit with two workers](#commit-with-two-workers).

For a single worker, use the following procedure. If the worker fails before it connects, stop the unused receiver and wait for it to exit. If initialization fails, you can repeat it with the same arguments before any launch attempt. A retry returns the same published lineage. After any launch attempt, use `run` with the saved lineage. Even a failed worker launch can reserve an epoch or leave temporary files. Extra launches can change the epoch numbers in the snapshots.

For a process crash, stop any remaining processes. Restart the receiver, worker and sender with the same directories, IDs and input. The worker resolves outstanding output before it listens for replay input. The sender resumes from the worker's saved position. A failed run can have committed results. Read the [receiver snapshot](../receiver/#interpret-a-snapshot) through its final `end` line and check the exit status. A later snapshot repeats earlier results.

The 4096-byte quota covers these short intervals. Longer input can require a larger [receiver quota](../receiver/#serve-one-connection). This example assumes trusted processes and intact local files. The guarantee covers committed records in the ledger. It does not cover host failure, storage loss or external effects of computations.
