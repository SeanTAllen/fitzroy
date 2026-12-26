# Short frames

Each record starts with the ASCII letter `F` and one byte that gives the body size. The body can contain 0 to 255 bytes. A different marker stops the worker.

Run `make build` at the project root. Use three terminals and OpenBSD netcat. Start the raw TCP receiver in the first terminal.

```sh
nc -l 127.0.0.1 9001 </dev/null
```

In the second terminal, start the worker.

```sh
build/release/short_frames 9001
```

The worker prints `listening 127.0.0.1 PORT`. In the third terminal, replace `PORT` with that number. Connect within 30 seconds of starting the worker.

```sh
printf 'F\002hiF\000F\003bye' | nc -N 127.0.0.1 PORT
```

The receiver prints three lines.

```text
hi

bye
```

The middle record has an empty body. The encoder still sends a newline. The worker reports `records 3` and exits.
