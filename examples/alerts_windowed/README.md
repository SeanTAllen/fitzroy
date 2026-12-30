# Windowed alerts

The worker totals each user's transactions in five-second windows by default. Pass `count` to group up to four transactions per user. A total above 2000 produces a deposit alert. A total below −2000 produces a withdrawal alert. The worker compares the total before it formats the alert. For example, 2000.001 triggers an alert that displays 2000. The worker counts every valid input frame.

Run `make build` at the project root. Use three terminals and OpenBSD netcat. Start a receiver in the first terminal.

```sh
nc -l 127.0.0.1 9001 </dev/null
```

Start the worker in the second terminal.

```sh
build/release/alerts_windowed 9001
```

Replace `PORT` with the port from the worker's `listening` line. Connect within 30 seconds. Send three transactions for user `a` in the third terminal.

```sh
{
  printf '\000\000\000\021\141\000\000\000\000\000\000\000\000\100\217\100\000\000\000\000\000'
  printf '\000\000\000\021\141\000\000\000\001\052\005\361\377\100\217\110\000\000\000\000\000'
  printf '\000\000\000\021\141\000\000\000\001\052\005\362\000\300\237\104\000\000\000\000\000'
} | nc -N 127.0.0.1 PORT
```

The receiver prints two lines.

```text
DepositAlert for a: 2001
WithdrawalAlert for a: -2001
```

The first event has timestamp zero. The first window therefore starts at zero for any random offset. The second transaction arrives at its last nanosecond. The amounts 1000 and 1001 total 2001. The third event at 5,000,000,000 nanoseconds closes that window and starts the next one with −2001. Closing the input flushes the second window. The worker reports `records 3`.

## Report overlapping totals

Restart the receiver. Start the worker with the `sliding` option.

```sh
build/release/alerts_windowed 9001 sliding
```

Use the new listening port for `PORT`. Send a deposit of 2001 at two seconds.

```sh
printf '\000\000\000\021\141\000\000\000\000\167\065\224\000\100\237\104\000\000\000\000\000' | nc -N 127.0.0.1 PORT
```

The worker uses five-second windows with a two-second slide and a two-second delay. The first window starts at zero. The second starts at two seconds. Both include the deposit. Closing the input flushes both totals. The worker reports `records 1`. Sliding windows print the last nanosecond of each window with or without checkpoints.

```text
DepositAlert for a: 2001 ending 4999999999
DepositAlert for a: 2001 ending 6999999999
```

## Handle late transactions

Add a fourth transaction just before the closing brace in the original three-transaction command. It deposits 2001 at timestamp zero after the first window has closed.

```sh
  printf '\000\000\000\021\141\000\000\000\000\000\000\000\000\100\237\104\000\000\000\000\000'
```

Restart the receiver and worker for each run. Use the new listening port each time. The worker reports `records 4` in all three runs.

- `build/release/alerts_windowed 9001` drops the late deposit. The receiver prints the same two alerts as before.
- `build/release/alerts_windowed 9001 fire` checks the late deposit separately. The receiver prints the deposit alert twice and then the withdrawal alert.
- `build/release/alerts_windowed 9001 oldest` adds the deposit to the open window. Its total becomes zero. The receiver prints only the first deposit alert.

## Release a short-lived key

Restart the receiver and run the worker in ephemeral mode.

```sh
build/release/alerts_windowed 9001 ephemeral
```

Use the new listening port for these five transactions.

```sh
{
  printf '\000\000\000\021\141\000\000\000\000\000\000\000\000\100\217\100\000\000\000\000\000'
  printf '\000\000\000\021\141\000\000\000\001\052\005\362\000\100\217\100\000\000\000\000\000'
  printf '\000\000\000\021\141\000\000\000\001\052\005\362\001\077\360\000\000\000\000\000\000'
  printf '\000\000\000\021\141\000\000\000\001\241\073\206\000\300\237\104\000\000\000\000\000'
  printf '\000\000\000\021\141\000\000\000\001\241\073\206\000\100\247\160\000\000\000\000\000'
} | nc -N 127.0.0.1 PORT
```

The receiver prints three lines.

```text
DepositAlert for a: 2001
WithdrawalAlert for a: -2001
DepositAlert for a: 3000
```

The first two deposits arrive at zero and five seconds. A third deposit one nanosecond later brings the total to 2001 and triggers the alert. The worker keeps the key for two seconds past the trigger time. At seven seconds it checks the late withdrawal separately and removes the key. The final deposit at the same timestamp starts a new window. Closing the input flushes it. The worker reports `records 5`.

## Count transactions

Restart the receiver. In the second terminal, select count windows.

```sh
build/release/alerts_windowed 9001 count
```

Replace `PORT` with the new listening port. Send four deposits of 501 followed by a withdrawal of 2001.

```sh
{
  for i in 1 2 3 4; do
    printf '\000\000\000\021\141\000\000\000\000\000\000\000\000\100\177\120\000\000\000\000\000'
  done
  printf '\000\000\000\021\141\000\000\000\000\000\000\000\000\300\237\104\000\000\000\000\000'
} | nc -N 127.0.0.1 PORT
```

If the four deposits arrive before a sweep separates them, the receiver prints two lines.

```text
DepositAlert for a: 2004
WithdrawalAlert for a: -2001
```

The fourth transaction closes the first group. Closing the input flushes the withdrawal. The worker reports `records 5`.

The worker schedules a sweep five seconds after it starts reading input and five seconds after each sweep finishes. Pending work can delay the sweep. Each sweep closes partial groups even during active input. The worker resets the total even when it sends no alert. Two deposits of 1100 on opposite sides of a sweep produce no alert.

## Count users

Restart the receiver. Start a worker with a status port.

```sh
build/release/alerts_windowed 9001 count status 0
```

With `status 0`, the system selects an available port. Use the port on the `listening` line for transactions. Use the port on the `status` line for queries.

In the third terminal, replace `PORT` with the transaction port. Send four deposits for user `a` and keep the connection open.

```sh
{
  for i in 1 2 3 4; do
    printf '\000\000\000\021\141\000\000\000\000\000\000\000\000\100\177\120\000\000\000\000\000'
  done
  read -r done
} | nc -N 127.0.0.1 PORT
```

Wait for the receiver to print `DepositAlert for a: 2004`. In a fourth terminal, replace `STATUS_PORT` with the status port.

```sh
build/release/external_sender -j -e 127.0.0.1:STATUS_PORT -t state-entity-count-query
```

The reply is `{"1":1}`. Stage 1 still holds one user after the count window closes. Press Enter in the third terminal to close the input.

You can append `status PORT` to a plain worker command, a `checkpoint` command or a committed `run` command. Put it after the optional frame count on `run`. Wait for the worker to print `listening` before you query restored keys. The count includes changes since the last checkpoint. A worker that restores a completed stream reports zero keys.

## Record format

Send a four-byte big-endian length of 17. The body contains one lowercase ASCII letter for the user, an unsigned 64-bit timestamp in nanoseconds and an IEEE 754 binary64 amount. Both numbers use big-endian byte order. The decoder rejects NaN and infinite amounts. This example uses floating-point addition. The worker adds transactions in arrival order within each pane. Sliding windows combine the pane totals in time order. Floating-point addition is not associative. Regrouping the amounts can change the total enough to trigger or suppress an alert.

See [Keyed windows](../../#keyed-windows) for the range timestamp limit, late events and the timing of partial groups.

## Restart between panes

Use a replay sender to preserve partial totals across worker restarts. Start the receiver as above. In a second terminal, create an empty checkpoint directory and start the worker.

```sh
work=$(mktemp -d)
mkdir "$work/state"
build/release/alerts_windowed 9001 checkpoint "$work/state" demo
```

In a third terminal, create four transactions one second apart. Each deposits 1500 for user `a`. Use the [length-prefixed input format](../replay_sender/#length-prefixed-input) so each transaction can contain any byte.

```sh
frames=$(mktemp)
python3 - "$frames" <<'PY'
import struct
import sys

with open(sys.argv[1], "wb") as out:
    for second in range(4):
        out.write(struct.pack(">IcQd", 17, b"a", second * 1_000_000_000, 1500))
PY
build/release/replay_sender 127.0.0.1 PORT "$frames" demo u32-be
```

Replace `PORT` with the worker's listening port. The worker saves the occupied panes after every two frames. It flushes the windows on `END` and saves the final state. The receiver prints two alerts.

```text
DepositAlert for a: 6000 ending 4999999999
DepositAlert for a: 3000 ending 6999999999
```

Check the worker’s exit status. It can fail after acknowledging frame four. Restart after a worker failure even if the sender succeeded.

To resume after an interruption, restart the receiver and worker with the same directory. Run the sender with the same input file, stream ID and the new listening port. A crash can repeat output since the last checkpoint. If the worker already saved the final state, the receiver gets no more alerts. Use a new directory and stream ID for a different input file.

## Restart within a tumbling window

Start a new receiver. Use the same four deposits from [Restart between panes](#restart-between-panes). Start the worker with a fresh directory and the `tumbling` option.

```sh
mkdir "$work/tumbling"
build/release/alerts_windowed 9001 checkpoint "$work/tumbling" totals tumbling
```

Send the file to the new listening port.

```sh
build/release/replay_sender 127.0.0.1 PORT "$frames" totals u32-be
```

The worker saves a total of 3000 after two frames. The other two deposits go into the same five-second window. Each deposit contributes to one window. On `END` the receiver prints one alert.

```text
DepositAlert for a: 6000 ending 4999999999
```

## Restart within a group

Start a new receiver. Use the same four deposits from [Restart between panes](#restart-between-panes). Give the count window a fresh checkpoint directory and stream ID. In the second terminal, run the worker.

```sh
mkdir "$work/groups"
build/release/alerts_windowed 9001 checkpoint "$work/groups" groups count
```

In the third terminal, replace PORT with the new listening port and run the sender.

```sh
build/release/replay_sender 127.0.0.1 PORT "$frames" groups u32-be
```

After two deposits the worker saves a count of two and a total of 3000. If the worker stops at that checkpoint, restart the receiver and repeat both commands with the same directory, file and stream ID. Update the port. The worker adds the last two deposits to the saved total. The fourth deposit closes the group.

```text
DepositAlert for a: 6000
```

With replay, the worker closes a partial group only when the sender sends END. A pause of five seconds leaves the group open. As with sliding windows, a crash before the next checkpoint can repeat an alert.

## Restart with short-lived keys

Start a new receiver. Use the same four deposits from [Restart between panes](#restart-between-panes). In the second terminal, start the worker with a fresh checkpoint directory and stream ID.

```sh
mkdir "$work/sessions"
build/release/alerts_windowed 9001 checkpoint "$work/sessions" sessions ephemeral
```

In the third terminal, replace `PORT` with the worker's listening port.

```sh
build/release/replay_sender 127.0.0.1 PORT "$frames" sessions u32-be
```

The deposits span three seconds. They leave the five-second window open until the sender sends `END`. The receiver prints one alert.

```text
DepositAlert for a: 6000
```

A pause leaves the window open. Replay checks each user only on that user's transactions and at `END`. If the worker stops after it saves two deposits, restart the receiver and repeat the worker and sender commands with the same directory, file and stream ID. Update the port. The worker restores the first 3000 and adds the last two deposits. A crash before the final save can repeat the alert.

## Commit window results

Use a current [receiver](../receiver/) and snapshot reader. Choose `count`, `sliding`, `tumbling` or `ephemeral`. Use the same mode for initialization and each run. The commands below use the four deposits of 1500 from the sliding window example. Keep the file named by `$frames` in the sender terminal.

Create a new job in the receiver terminal. Save both IDs outside the two directories. Keep durable copies before you start the job.

```sh
mkdir -m 700 alerts-job || exit 1
mkdir -m 700 alerts-job/ledger alerts-job/worker || exit 1
build/release/receiver init alerts-job/ledger >alerts-job/id || exit 1
id=$(cat alerts-job/id) || exit 1
build/release/receiver read alerts-job/ledger "$id" || exit 1
build/release/alerts_windowed init alerts-job/worker demo ephemeral "$id" >alerts-job/lineage || exit 1
```

Start the receiver.

```sh
build/release/receiver serve alerts-job/ledger "$id" --port 0 --quota 1048576
```

In a second terminal, replace `RECEIVER_PORT` with the port the receiver prints.

```sh
build/release/alerts_windowed run alerts-job/worker demo ephemeral "$(cat alerts-job/id)" "$(cat alerts-job/lineage)" RECEIVER_PORT
```

In the sender terminal, replace `PORT` with the port the worker prints.

```sh
build/release/replay_sender 127.0.0.1 PORT "$frames" demo u32-be
```

Check that all three commands exit successfully. The sender can report success even if the worker fails after acknowledging the last input frame. Read the ledger in the receiver terminal.

```sh
build/release/receiver read alerts-job/ledger "$id"
```

The first two intervals cover two deposits each. Neither contains a record. On `END` the worker commits checkpoint 3 at position 4. Its only record has frame zero and ordinal 1. The payload decodes to `DepositAlert for a: 6000` followed by a newline. The snapshot uses version 2.

The worker checkpoints every two frames by default. To change the interval, add a frame count after `RECEIVER_PORT` on the `run` command. Use decimal digits without leading zeros. The range is 1 through 18446744073709551615. For example, append `3` to checkpoint after the third deposit. On `END`, the worker saves the fourth deposit and then commits the final alert. The window still contains all four deposits.

A larger interval spreads the cost of a checkpoint over more frames. All output from one checkpoint interval must fit in the receiver quota. The sender can have more input to replay after a crash. You can change the interval on restart.

If the job stops early, repeat the serve, run and sender commands with the same IDs, directories and input file. Update both ports. Send `END` again even if the worker resumes at position 4. The worker sends no extra input acknowledgment for the final window results. If the final results exceed the receiver quota, increase `--quota` on restart. All final results share one interval.
