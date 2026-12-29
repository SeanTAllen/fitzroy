# Windowed alerts

The worker totals each user's transactions in five-second windows. A total above 2000 produces a deposit alert. A total below −2000 produces a withdrawal alert. The worker compares the total before it formats the alert. For example, 2000.001 triggers an alert that displays 2000. The worker counts every valid input frame.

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

## Record format

Send a four-byte big-endian length of 17. The body contains one lowercase ASCII letter for the user, an unsigned 64-bit timestamp in nanoseconds and an IEEE 754 binary64 amount. Both numbers use big-endian byte order. The decoder rejects NaN and infinite amounts. This example uses floating-point addition. The worker adds transactions in arrival order in one pane. Floating-point addition is not associative. Regrouping the amounts can change the total enough to trigger or suppress an alert.

See [Tumbling windows](../../#tumbling-windows) for the timestamp limit, late events and idle input.
