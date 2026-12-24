# Fitzroy

Fitzroy is a stream processing project in Pony.

## Status

The [passthrough example](examples/README.md) runs as a single worker. The stream processing API is still in development.

## Build and test

Use Linux with kernel 5.3 or later, GNU Make, the OpenSSL 3 development libraries, [ponyc 0.78.2](https://github.com/ponylang/ponyc/releases/tag/0.78.2) and [Corral 0.9.2](https://github.com/ponylang/corral/releases/tag/0.9.2). Run these commands from the project root.

```sh
corral fetch
make lint
make test
make test config=debug
```

`make build` compiles the examples, test runner and test fixture into `build/release/`. Set `config=debug` to use `build/debug/` instead. `make integration` runs only the process tests. `make test` and `make integration` run the two 30-second deadline tests together.

## Run the passthrough example

Start `build/release/passthrough`. It prints `listening 127.0.0.1 PORT` with the port that the OS assigned. From another terminal, replace `PORT` with that number and send two records with OpenBSD netcat.

```sh
printf '\000\000\000\002hi\000\000\000\001\n' | nc -N 127.0.0.1 PORT
```

The client receives `hi` and a newline. The worker prints `ready` when the connection starts and `records 2` when it closes. The worker accepts one client and has a 30-second deadline from startup.

Read responses while you send records. Otherwise, both socket buffers can fill and block progress. After the last record, close the write side of the connection and keep reading until the worker closes its end.

Each frame starts with a four-byte unsigned big-endian payload length. The maximum payload is 1 MiB. A length of zero counts as one empty record. A partial frame at close or an oversized length causes a nonzero exit.

The count describes complete frames that the worker decoded. A TCP close does not tell the worker whether the client received every byte. The integration tests check the bytes at the client and the count at the worker.
