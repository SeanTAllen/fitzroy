# Two sinks

Each vote updates the total for one letter. One receiver gets a line of text. The other gets the same total as a nine-byte record. Both encoders use the result of a single call to `AddVotes`.

Run `make build` at the project root. Use OpenBSD netcat in separate terminals for the two receivers. Start the text receiver first.

```sh
nc -l 127.0.0.1 9001 </dev/null
```

Start the binary receiver. GNU `od` shows one record per line.

```sh
nc -l 127.0.0.1 9002 </dev/null | od -An -v -tx1 -w9
```

Start the worker in another terminal.

```sh
build/release/two_sinks 9001 9002
```

The worker prints `listening 127.0.0.1 PORT`. Replace `PORT` with the assigned port. Send three votes within the 30-second setup interval.

```sh
{
  printf '\000\000\000\005a\000\000\000\003'
  printf '\000\000\000\005b\000\000\000\002'
  printf '\000\000\000\005a\000\000\000\004'
} | nc -N 127.0.0.1 PORT
```

The text receiver shows the letter and its current total.

```text
a 3
b 2
a 7
```

The binary receiver shows the ASCII letter followed by an unsigned 64-bit big-endian count.

```text
 61 00 00 00 00 00 00 00 03
 62 00 00 00 00 00 00 00 02
 61 00 00 00 00 00 00 00 07
```

The worker reports `records 3` after it closes both output connections. A slow receiver can delay both streams. A connection failure stops the run. The receivers can have different numbers of records when this happens.

## Two workers

Start both receivers again. Start the sink worker with `build/release/two_sinks 9001 9002 listen 9003`. Start the source worker with `build/release/two_sinks 9001 9002 connect 9003`. Send votes to the input address that the source worker prints. The source worker updates the totals with `local_key_by`. The sink worker encodes each total for both receivers.
