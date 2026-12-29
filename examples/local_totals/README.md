# Local and global payment totals

Two workers receive payments for the same user. Each keeps its own subtotal per user. The listening worker adds each payment once to a shared total across users. Adding the subtotals instead would count earlier payments again.

Run `make build` at the project root. Use four terminals on one trusted host with OpenBSD netcat. In the first terminal, start a TCP receiver.

```sh
nc -l 127.0.0.1 9001 </dev/null
```

Start the listening worker in the second terminal.

```sh
build/release/local_totals 9001 listen 0
```

From its `peer 127.0.0.1 PORT` line, copy the port to the command in the third terminal.

```sh
build/release/local_totals 9001 connect PEER_PORT
```

To choose fixed input ports, append `LEFT_PORT RIGHT_PORT` to both commands. Use zero for a port that the OS assigns.

Both workers print `listening 127.0.0.1 PORT`. Use the connector's port for `LEFT_PORT` and the listener's port for `RIGHT_PORT`. Connect both senders within 30 seconds of starting the listening worker.

In the fourth terminal, send two payments for user `a` to the left input. Each frame has a four-byte big-endian length, a lowercase ASCII letter and an unsigned byte for the amount. Both workers discard payments of zero.

```sh
printf '\000\000\000\002a\002\000\000\000\002a\003' | nc -N 127.0.0.1 LEFT_PORT
```

After the receiver prints two lines, send two more payments to the right input.

```sh
printf '\000\000\000\002a\007\000\000\000\002a\013' | nc -N 127.0.0.1 RIGHT_PORT
```

Each result lists the source worker, user, amount, local subtotal, sink worker and global total.

```text
connect a 2 2 listen 2
connect a 3 5 listen 5
listen a 7 7 listen 12
listen a 11 18 listen 23
```

The connector reports two input frames. The listener reports four. When both senders run at once, the order across inputs can change. Each source keeps its own order. The final global total remains 23.
