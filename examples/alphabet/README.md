# Alphabet

The worker keeps a separate total for each lowercase ASCII letter. Each vote adds an unsigned 32-bit count to the total for one letter. The worker sends the updated total, even when the vote adds zero.

Run `make build` at the project root. Use three terminals and OpenBSD netcat. Start the raw TCP receiver in the first terminal. GNU `od` shows one output record per line.

```sh
nc -l 127.0.0.1 9001 </dev/null | od -An -v -tx1 -w13
```

In the second terminal, start the worker.

```sh
build/release/alphabet 9001
```

The worker prints `listening 127.0.0.1 PORT`. In the third terminal, replace `PORT` with that number. Connect within 30 seconds of starting the worker.

```sh
{
  printf '\000\000\000\005a\000\000\000\002'
  printf '\000\000\000\005b\000\000\000\003'
  printf '\000\000\000\005a\000\000\000\005'
} | nc -N 127.0.0.1 PORT
```

The receiver shows totals of 2 for `a`, 3 for `b` and 7 for `a`. The worker reports `records 3` and exits.

```text
 00 00 00 09 61 00 00 00 00 00 00 00 02
 00 00 00 09 62 00 00 00 00 00 00 00 03
 00 00 00 09 61 00 00 00 00 00 00 00 07
```

## Record format

All integers use big-endian byte order. The four-byte length counts only the bytes after it.

| Direction | Length | Body |
| --- | --- | --- |
| Input | 5 | One ASCII letter from `a` to `z`, then a U32 count |
| Output | 9 | The same letter, then its U64 total |

The decoder rejects other body sizes and letters. The computation fails if the new total exceeds the range of U64. Either error stops the run. A new run starts from zero for every letter.

## Worker codecs

The application registers `VotesWire` for `Votes` and `LetterTotalWire` for `LetterTotal`. The worker codecs use a letter followed by a big-endian count. A vote has a four-byte count. A total has an eight-byte count. Neither codec includes a length header.

This example runs locally, so Fitzroy ignores the registrations. The TCP source also uses `VotesWire.decode` to read the body of each input frame.
