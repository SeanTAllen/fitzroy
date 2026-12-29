# Worker-local alerts

Each transaction names one user. The source worker keeps track of whether that user has an unpaired transaction. A flag records whether the user has made an odd number of transactions. Each time a transaction completes a pair, the source worker sends the user ID to the sink worker. The sink worker reports the number of transactions in complete pairs for that user.

Run `make build` at the project root. Use four terminals on a trusted host with OpenBSD netcat. Start the receiver in the first terminal.

```sh
nc -l 127.0.0.1 9001 </dev/null
```

In the second terminal, start the worker that owns the sink.

```sh
build/release/alerts_local_aggregations 9001 listen 0
```

It prints `peer 127.0.0.1 PORT`. Replace `PEER_PORT` with that port in the third terminal.

```sh
build/release/alerts_local_aggregations 9001 connect PEER_PORT
```

The source worker prints `listening 127.0.0.1 PORT`. Replace `INPUT_PORT` with that port in the fourth terminal. Connect within 30 seconds of starting the first worker.

```sh
for user in a b a a b a b; do
  printf '\000\000\000\001%s' "$user"
done | nc -N 127.0.0.1 INPUT_PORT
```

Each frame has a four-byte big-endian length of 1 and one lowercase ASCII letter. Both workers report `records 7`. The receiver gets three lines.

```text
a 2
b 2
a 4
```

The last transaction for b has no match. It contributes nothing to the reported total. A new run starts with empty state.

To run the pipeline in one process, start the receiver again. Run `build/release/alerts_local_aggregations 9001` and send the same input to its listening port.

## Count pairs across users

Restart the receiver. Run these commands in the second and third terminals. Use the new peer port.

```sh
build/release/alerts_local_aggregations 9001 all listen 0
build/release/alerts_local_aggregations 9001 all connect PEER_PORT
```

Send the same seven transactions to the new input port. The source worker uses `local_collect()` to group consecutive transactions into pairs across users. The sink worker uses `collect()` to count the transactions in all complete pairs. Each line gives the user who completed the pair and the running total.

```text
b 2
a 4
a 6
```

The first pair contains one transaction from a and one from b. The last transaction from b has no partner. Only the source worker receives input frames. Use `build/release/alerts_local_aggregations 9001 all` to run both stages in one process.
