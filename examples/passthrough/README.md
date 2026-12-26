# Passthrough

Run `make build` at the project root. Use three terminals and OpenBSD netcat. Start the raw TCP receiver in the first terminal.

```sh
nc -l 127.0.0.1 9001 </dev/null
```

In the second terminal, start the worker.

```sh
build/release/passthrough 9001
```

The worker prints `listening 127.0.0.1 PORT`. In the third terminal, replace `PORT` with that number. Connect within 30 seconds of starting the worker.

```sh
printf '\000\000\000\002hi\000\000\000\001\n' | nc -N 127.0.0.1 PORT
```

The worker prints `ready` when it accepts the sender. The receiver prints `hi` and a newline. The sender closes its write side after the second record. Once the receiver closes, the worker prints `records 2` and exits.
