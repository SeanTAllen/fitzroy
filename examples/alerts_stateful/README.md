# Stateful alerts

Each user has two accounts. The worker reports the account total and the user's combined total after each transaction. The first stage keeps state for each user and account pair. The second stage uses only the user as its key. Both stages add the original amount. Adding the account subtotal again would count earlier transactions twice.

Run `make build` at the project root. Use three terminals and OpenBSD netcat.

Start the TCP receiver in the first terminal.

```sh
nc -l 127.0.0.1 9001 </dev/null
```

Start the worker in the second terminal.

```sh
build/release/alerts_stateful 9001
```

The worker prints `listening 127.0.0.1 PORT`. Replace `PORT` in the third terminal with that number. Connect within 30 seconds. Send 258 to account 0 and 5 to account 1 for user a. Send 7 to account 0 for user z. Then add 1 to the first account for user a.

```sh
{
  printf '\000\000\000\012a\000\000\000\000\000\000\000\001\002'
  printf '\000\000\000\012a\001\000\000\000\000\000\000\000\005'
  printf '\000\000\000\012z\000\000\000\000\000\000\000\000\007'
  printf '\000\000\000\012a\000\000\000\000\000\000\000\000\001'
} | nc -N 127.0.0.1 PORT
```

The worker reports `records 4` and exits. The receiver shows the user, account, account total and user total on each line.

```text
a 0 258 258
a 1 5 263
z 0 7 7
a 0 259 264
```

## Record format

Each frame starts with a four-byte big-endian unsigned length of 10. The body contains a lowercase ASCII letter for the user, one byte with the value 0 or 1 for the account, and an unsigned 64-bit big-endian amount. The worker stops on an invalid frame or if a total exceeds the range of `U64`.

This example uses one worker. Restarting the worker resets all totals to zero.
