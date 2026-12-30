# Receiver

Create an output ledger and inspect its first snapshot. The receiver keeps committed records in checkpoint order. It can also serve one worker that uses the Fitzroy commit protocol. Use it with [Committed Word Count](../committed_word_count/). The other application examples use raw TCP output.

## Create and read a ledger

Run the commands from the project root. Use a private directory on a local POSIX filesystem that supports non-blocking exclusive `flock` on directories and regular files, atomic rename and directory sync. Use direct paths without `..` components. The ledger directory must exist. It must be empty when you start provisioning it. Do not use a symlink.

```sh
corral fetch || exit 1
make build || exit 1
umask 077
mkdir job || exit 1
mkdir job/output || exit 1
id=$(build/release/receiver init job/output) || exit 1
(set -C; printf '%s\n' "$id" >job/receiver.id) || exit 1
build/release/receiver read job/output "$id" || exit 1
```

The first line of the snapshot contains your new ID. For example, `read` can print

```text
snapshot 1 72656365697665722d31323334353637 0
unbound
end 0
```

`init` prints a nonzero 16-byte ID as 32 lowercase hexadecimal digits. Save it outside the ledger before you start the server. Keep a durable copy with the job before you first serve the ledger. The shell command above does not sync the ID file or its directory to disk. Never redirect `init` to an existing ID file. The shell can truncate that file before the command starts.

If provisioning stops early or you lose its output, run `init` again on the same directory. An unbound ledger keeps its published ID. Once a worker binds the ledger, `init` fails. On restart, read the ID you saved.

```sh
id=$(cat job/receiver.id) || exit 1
build/release/receiver read job/output "$id" >job/snapshot || exit 1
```

Both `read` and `serve` check the ID. They reject a ledger directory that contains any of the [eight filenames reserved for paired workers](../../README.md#checkpoints-and-recovery). Keep all redirected output outside the ledger. Do not edit or delete files in the ledger. Allow space for all committed output as long as the job needs it.

## Serve one connection

This command waits for a compatible worker. Use the port it prints when you start the committed worker.

```sh
id=$(cat job/receiver.id) || exit 1
build/release/receiver serve job/output "$id" --port 0 --quota 10485760
```

The receiver takes the writer lock and verifies the ledger. It prints `listening 127.0.0.1 PORT` with the bound port. Use a trusted host. A probe connection consumes the only session. The receiver can wait indefinitely for a worker or for more live input. Use the address as soon as the receiver prints it. The receiver prints `confirmed` after it receives the worker's final confirmation and the connection closes. Check both processes' exit statuses separately.

Use the options in the order shown. Write decimal integers without signs or leading zeros. The port ranges from 0 through 65535. With port zero, the OS selects an available port. The quota is an unsigned 64-bit byte limit for each new checkpoint interval. Each output record consumes 28 bytes plus its payload size. Even an empty result costs 28 bytes. A quota of zero allows a checkpoint only when the interval produces no results. You can change the quota on restart. It does not limit the size of an interval already prepared.

## Interpret a snapshot

The ledger contains a manifest file that identifies the committed intervals. `read` opens one version of the manifest and verifies all those intervals before it prints the header. It then reads the records a second time. You can run it while the server holds the writer lock. Later reads can repeat earlier records. Each read can omit later commits.

The first line gives the format version, receiver ID and last committed input position. A bound ledger replaces `unbound` with a binding line. For example, this snapshot has two results from frame 2 and no results in checkpoint 2.

```text
snapshot 1 72656365697665722d31323334353637 7
binding 6c696e656167652d4142434445464748 696e00 646f6e65
interval 3 1 4 2
record 1 2 1 -
record 2 2 2 00ff0100
interval 4 2 7 0
end 7
```

* `binding` gives the job lineage, stream ID and schema ID.
* `interval` gives the creation epoch, checkpoint number, final input position and record count. The creation epoch stays the same if a later session commits the interval.
* `record` gives the sequence within the interval, original input frame, ordinal within that frame and payload. Each sequence and ordinal starts at 1. Use the receiver ID, stream ID, frame and ordinal together to identify a result. A dash means an empty payload.
* `end` repeats the position from the first line.

The format uses ASCII, one space between fields and LF after every line. Positions and counters use unsigned 64-bit decimal without signs or leading zeros. Preserve the full range through 18446744073709551615. All byte fields use lowercase hex. The stream ID, schema ID and payload can each contain up to 1 MiB before encoding. Allow more than 4 MiB for a binding line and more than 2 MiB for a record line. Protect the snapshot as you would the original data.

Treat all records as provisional until the counts match, the final position matches the header, EOF follows the end line and the command exits with status zero. Compare the position with the expected input length in frames. A bound ledger can have position zero. If the receiver has prepared the next interval, the snapshot omits that interval until the receiver publishes its commit. `read` can open a new manifest before the directory sync finishes. Check the worker and server outcomes separately. A failed command does not imply rollback.

### Recognize the final window results

The receiver can store a separate interval for results that a worker emits on `END`. This interval repeats the preceding input position and advances the checkpoint number. It closes the ledger to new intervals. The receiver prints snapshot version 2 only when the committed history includes this interval. All earlier snapshots use version 1.

For example, the worker has committed one result at frame 7. It commits one more result when it closes a partial window. Both results have the same payload. Frame zero identifies the result from `END`.

```text
snapshot 2 72656365697665722d31323334353637 7
binding 6c696e656167652d4142434445464748 696e00 646f6e65
interval 3 1 7 1
record 1 7 1 61
interval 3 2 7 1
record 1 0 1 61
end 7
```

If the job commits a separate interval on `END` and the stream is nonempty, check for that interval even after you see the expected input length. It can contain zero records. If you poll the ledger, track the checkpoint number. In this example, the position stays at 7 when the worker commits checkpoint 2. An empty stream has no final interval.

Upgrade the receiver and snapshot reader before starting a job that sends final window results. An older receiver can accept the input checkpoints and fail when the worker sends the final interval. All results from `END` must fit in one interval. If they exceed the quota, increase `--quota` and repeat `END` on restart. Reducing the input checkpoint interval cannot split these results.

## Run from Pony

`Main` calls `Fitzroy.run_receiver(env)` once. Pass the real process environment. For `read` and `serve`, `Fitzroy.run_receiver` starts actors and can return before they finish. The executable waits for them to finish. Reserve stdout and the exit code for the receiver. Send other diagnostics to stderr. The receiver writes directly to POSIX stdout. On failure, it reports the error through `env.err` and calls `env.exitcode(1)`. Use a blocking output stream. Drain a pipe while the command runs and check the producer's exit status separately. A blocked write can stall the process. Successful writes show that the OS accepted the bytes. The command does not sync a redirected file to disk.
