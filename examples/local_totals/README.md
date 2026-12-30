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

## Expand the left input

Restart the receiver. Run both workers with `units` as the last argument. Use the new peer port.

```sh
build/release/local_totals 9001 listen 0 units
build/release/local_totals 9001 connect PEER_PORT units
```

Send the same frames to the new input ports. Wait for five lines from the left input before sending the right payments. The connector splits each left payment into units before updating the subtotal. Each unit still belongs to its original frame. The example sets a limit of ten units per left payment. A larger payment stops the run after the first ten units. Fitzroy does not roll back earlier writes.

```text
connect a 1 1 listen 1
connect a 1 2 listen 2
connect a 1 3 listen 3
connect a 1 4 listen 4
connect a 1 5 listen 5
listen a 7 7 listen 12
listen a 11 18 listen 23
```

The frame counts stay at two and four. If you send to both inputs at once, a right payment can come between the two left payments. It cannot come between units from the same payment.

## Query both workers

Repeat the first example without `units`. Append `status 0` to both worker commands. Each worker prints its status address first. You can also enable status on just one worker.

Prepare the commands before you start the listener. Both senders still need to connect within 30 seconds. After the receiver prints the first two lines from the left sender, run this command twice. Replace `PORT` with the connector's status port first and the listener's status port second.

```sh
build/release/external_sender --json --external 127.0.0.1:PORT --type state-entity-count-query
```

The listener replies `{"4":0,"5":1}`. Stage 4 has no users on the right input yet. Stage 5 has one key for all payments. The same query on the connector returns `{"2":1}` for the one user on the left input. Stages 1 and 3 hold no keys.

Now send the right payments. See [Query cluster status](../../#query-cluster-status) for the other queries.
