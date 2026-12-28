# Stateless alerts

The worker sends a deposit alert for an amount above 1000 and a withdrawal alert for an amount below −1000. It counts every input. The filter returns an empty iterator for amounts in the inclusive range from −1000 to 1000.

Run `make build` at the project root. Use three terminals and OpenBSD netcat.

Start the TCP receiver in the first terminal.

```sh
nc -l 127.0.0.1 9001 </dev/null
```

Start the worker in the second terminal.

```sh
build/release/alerts_stateless 9001
```

The worker prints `listening 127.0.0.1 PORT`. Replace `PORT` in the third terminal with that number. Connect within 30 seconds. Send 1000, 1000.5, −1000 and −1000.5 in that order.

```sh
{
  printf '\000\000\000\010\100\217\100\000\000\000\000\000'
  printf '\000\000\000\010\100\217\104\000\000\000\000\000'
  printf '\000\000\000\010\300\217\100\000\000\000\000\000'
  printf '\000\000\000\010\300\217\104\000\000\000\000\000'
} | nc -N 127.0.0.1 PORT
```

The worker reports `records 4` and exits. The receiver shows two lines.

```text
DepositAlert: 1000.5
WithdrawalAlert: -1000.5
```

## Record format

Each input frame starts with a four-byte big-endian unsigned length of 8. The body is a big-endian IEEE 754 binary64 value. The worker rejects NaN, infinity and bodies of other lengths. Each output is a line of text with a trailing newline.
